"""Airflow DAG to trigger synthetic Kafka backfill runs."""

from __future__ import annotations

import os
import subprocess
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_ROOT = Path(os.environ.get("FINWATCH_HOME", "/opt/finwatch"))
GENERATOR_PATH = PROJECT_ROOT / "utils/generate_transactions.py"
DEFAULT_MAX_EVENTS = int(os.environ.get("BACKFILL_MAX_EVENTS", "5000"))


def build_command(max_events: int = DEFAULT_MAX_EVENTS) -> str:
    cmd = [
        "python",
        str(GENERATOR_PATH),
        "--bootstrap-servers",
        os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "--topic",
        os.environ.get("KAFKA_TOPIC", "transactions"),
        "--fraud-rate",
        os.environ.get("BACKFILL_FRAUD_RATE", "0.05"),
        "--max-events",
        str(max_events),
    ]
    return " ".join(cmd)


def build_dag() -> DAG:
    dag = DAG(
        dag_id="finwatch_backfill_transactions",
        description="Ad-hoc DAG to backfill Kafka with synthetic events",
        schedule_interval=None,
        start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
        catchup=False,
        tags=["finwatch", "backfill"],
        default_args={"owner": "finwatch", "retries": 0},
    )

    command = build_command()

    with dag:
        BashOperator(
            task_id="run_backfill_generator",
            bash_command=f"cd {PROJECT_ROOT} && {command}",
        )

    return dag


dag = build_dag()
