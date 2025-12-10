"""Airflow DAG that runs PSI-based drift detection with Slack alerts."""

from __future__ import annotations

import json
import math
import os
from datetime import timedelta
from pathlib import Path
from typing import Dict, Tuple

import numpy as np
import pandas as pd
import pendulum
import psycopg2
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_ROOT = Path(os.environ.get("FINWATCH_HOME", "/opt/finwatch"))
BASELINE_PATH = Path(
    os.environ.get("DRIFT_BASELINE_PATH", PROJECT_ROOT / "data/raw/transactions.csv")
)
POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN",
    "host=postgres port=5432 dbname=finwatchdb user=finwatch password=finwatch",
)
PSI_THRESHOLD = float(os.environ.get("PSI_THRESHOLD", "0.25"))
SLACK_WEBHOOK_URL = os.environ.get("SLACK_WEBHOOK_URL", "")
LOOKBACK_HOURS = int(os.environ.get("DRIFT_LOOKBACK_HOURS", "24"))

NUMERIC_FEATURES = {"amount": 10}
CATEGORICAL_FEATURES = ["hour_of_day", "merchant_category"]


def _load_baseline() -> pd.DataFrame:
    if not BASELINE_PATH.exists():
        raise FileNotFoundError(
            f"Baseline dataset not found at {BASELINE_PATH}. Set DRIFT_BASELINE_PATH."
        )
    df = pd.read_csv(BASELINE_PATH)
    df["hour_of_day"] = pd.to_datetime(df["timestamp"], utc=True).dt.hour
    return df


def _fetch_current() -> pd.DataFrame:
    conn = psycopg2.connect(POSTGRES_DSN)
    query = f"""
        SELECT amount,
               EXTRACT(HOUR FROM event_timestamp) AS hour_of_day,
               merchant_category
        FROM transactions_scored
        WHERE event_timestamp >= NOW() - INTERVAL '{LOOKBACK_HOURS} hours'
    """
    df = pd.read_sql(query, conn)
    conn.close()
    return df


def _psi_numeric(expected: pd.Series, actual: pd.Series, bins: int) -> float:
    if expected.empty or actual.empty:
        return 0.0
    quantiles = np.linspace(0, 1, bins + 1)
    cuts = np.unique(np.quantile(expected, quantiles))
    if len(cuts) <= 2:
        cuts = np.linspace(expected.min(), expected.max(), bins + 1)
    expected_counts, _ = np.histogram(expected, bins=cuts)
    actual_counts, _ = np.histogram(actual, bins=cuts)
    expected_perc = expected_counts / expected_counts.sum()
    actual_perc = actual_counts / actual_counts.sum()
    epsilon = 1e-6
    psi = np.sum(
        (actual_perc - expected_perc)
        * np.log((actual_perc + epsilon) / (expected_perc + epsilon))
    )
    return float(psi)


def _psi_categorical(expected: pd.Series, actual: pd.Series) -> float:
    categories = set(expected.dropna().unique()).union(set(actual.dropna().unique()))
    epsilon = 1e-6
    psi = 0.0
    exp_total = expected.size
    act_total = actual.size
    if exp_total == 0 or act_total == 0:
        return 0.0
    for cat in categories:
        exp_ratio = max(epsilon, (expected == cat).sum() / exp_total)
        act_ratio = max(epsilon, (actual == cat).sum() / act_total)
        psi += (act_ratio - exp_ratio) * math.log(act_ratio / exp_ratio)
    return float(psi)


def _post_to_slack(message: str) -> None:
    if not SLACK_WEBHOOK_URL:
        return
    try:
        requests.post(SLACK_WEBHOOK_URL, json={"text": message}, timeout=5)
    except requests.RequestException:
        pass


def detect_drift(**context) -> Dict[str, float]:
    baseline = _load_baseline()
    current = _fetch_current()
    if current.empty:
        context["ti"].xcom_push(key="psi_results", value={})
        return {}

    results: Dict[str, float] = {}

    for feature, bins in NUMERIC_FEATURES.items():
        results[feature] = _psi_numeric(baseline[feature], current[feature], bins)

    for feature in CATEGORICAL_FEATURES:
        results[feature] = _psi_categorical(baseline[feature], current[feature])

    drifting = {k: v for k, v in results.items() if v >= PSI_THRESHOLD}
    if drifting:
        msg = "\n".join([f"• {k}: PSI={v:.3f}" for k, v in drifting.items()])
        slack_message = (
            f"*:warning: FinWatch Drift Alert*\nLookback: last {LOOKBACK_HOURS}h\n" + msg
        )
        _post_to_slack(slack_message)

    context["ti"].xcom_push(key="psi_results", value=results)
    return results


def summarize(**context) -> None:
    results = context["ti"].xcom_pull(task_ids="detect_drift", key="psi_results") or {}
    print(json.dumps(results, indent=2))


def build_dag() -> DAG:
    default_args = {
        "owner": "finwatch",
        "retries": 0,
    }

    dag = DAG(
        dag_id="finwatch_drift_detection",
        description="PSI-based drift detection with Slack notifications",
        schedule_interval="0 */6 * * *",
        start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
        catchup=False,
        default_args=default_args,
        tags=["finwatch", "monitoring"],
    )

    with dag:
        detect = PythonOperator(task_id="detect_drift", python_callable=detect_drift)
        summarize_task = PythonOperator(task_id="summarize", python_callable=summarize)
        detect >> summarize_task

    return dag


dag = build_dag()
