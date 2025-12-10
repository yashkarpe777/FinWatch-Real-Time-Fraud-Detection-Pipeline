"""Airflow DAG for daily LightGBM retraining."""

from __future__ import annotations

import json
import logging
import os
import shutil
import subprocess
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_ROOT = Path(os.environ.get("FINWATCH_HOME", "/opt/finwatch"))
DATASET_PATH = Path(
    os.environ.get("TRAINING_DATA_PATH", PROJECT_ROOT / "data/raw/transactions.csv")
)
ARTIFACT_DIR = Path(
    os.environ.get("MODEL_ARTIFACT_DIR", "/opt/airflow/model_artifacts")
)

TARGET_FILES = [
    "model.pkl",
    "preprocess.pkl",
    "feature_list.json",
    "metrics.json",
]


def _ensure_paths() -> None:
    if not DATASET_PATH.exists():
        raise FileNotFoundError(
            f"Training dataset not found at {DATASET_PATH}. Set TRAINING_DATA_PATH."
        )
    ARTIFACT_DIR.mkdir(parents=True, exist_ok=True)


def train_candidate(**context) -> str:
    """Train LightGBM model and store candidate artifacts."""

    _ensure_paths()
    timestamp = pendulum.now("UTC").format("YYYYMMDDHHmmss")
    candidate_dir = ARTIFACT_DIR / f"candidate_{timestamp}"
    candidate_dir.mkdir(parents=True, exist_ok=True)

    cmd = [
        "python",
        "model/train_model.py",
        "--dataset",
        str(DATASET_PATH),
        "--artifact-dir",
        str(candidate_dir),
    ]
    logging.info("Running training command: %s", " ".join(cmd))
    subprocess.run(cmd, check=True, cwd=str(PROJECT_ROOT))

    context["ti"].xcom_push(key="candidate_dir", value=str(candidate_dir))
    return str(candidate_dir)


def compare_and_promote(**context) -> None:
    """Compare ROC AUC and promote candidate artifacts if better."""

    candidate_dir = Path(context["ti"].xcom_pull(task_ids="train_candidate"))
    new_metrics_path = candidate_dir / "metrics.json"
    if not new_metrics_path.exists():
        raise FileNotFoundError(
            f"Candidate metrics missing at {new_metrics_path}. Training likely failed."
        )

    with open(new_metrics_path, "r", encoding="utf-8") as fp:
        candidate_metrics = json.load(fp)
    new_auc = float(candidate_metrics.get("roc_auc", 0))

    existing_metrics_path = ARTIFACT_DIR / "metrics.json"
    current_auc = 0.0
    if existing_metrics_path.exists():
        with open(existing_metrics_path, "r", encoding="utf-8") as fp:
            current_metrics = json.load(fp)
            current_auc = float(current_metrics.get("roc_auc", 0))

    if not existing_metrics_path.exists() or new_auc >= current_auc:
        logging.info(
            "Promoting candidate artifacts (new AUC %.4f vs current %.4f)",
            new_auc,
            current_auc,
        )
        for filename in TARGET_FILES:
            src = candidate_dir / filename
            if src.exists():
                shutil.copy(src, ARTIFACT_DIR / filename)
        logging.info("Promotion complete.")
    else:
        logging.info(
            "Keeping existing model (current %.4f better than new %.4f)",
            current_auc,
            new_auc,
        )


def build_dag() -> DAG:
    default_args = {
        "owner": "finwatch",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    }

    dag = DAG(
        dag_id="finwatch_retrain_model",
        description="Daily LightGBM retraining with AUC guardrail",
        schedule_interval="0 2 * * *",
        start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
        catchup=False,
        default_args=default_args,
        tags=["finwatch", "ml"],
    )

    with dag:
        train_task = PythonOperator(
            task_id="train_candidate",
            python_callable=train_candidate,
        )

        promote_task = PythonOperator(
            task_id="compare_and_promote",
            python_callable=compare_and_promote,
        )

        train_task >> promote_task

    return dag


dag = build_dag()
