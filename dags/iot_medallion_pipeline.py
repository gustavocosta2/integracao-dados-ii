"""DAG Apache Airflow orquestrando o pipeline Medalhão IoT (Bronze -> Silver -> Gold)."""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


def build_airflow_batch_id(logical_date_nodash: str, seed: int = 42) -> str:
    """Constrói batch_id determinístico por janela de execução do Airflow."""
    return f"af_{logical_date_nodash}_{seed}"


def task_ingest_bronze(**context) -> dict:
    from iot_platform.run_ingestion import run_pipeline

    batch_id = build_airflow_batch_id(context["ts_nodash"])
    bronze_only = os.getenv("AIRFLOW_BRONZE_ONLY", "0") == "1"
    return run_pipeline(
        count_per_sensor=5,
        seed=42,
        anomaly_rate=0.2,
        batch_id=batch_id,
        bronze_only=bronze_only,
    )


default_args = {
    "owner": "iot-team",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="iot_medallion_pipeline",
    description="Orquestra ingestao IoT (Bronze), limpeza Iceberg (Silver), KPIs (Gold) e validacao.",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    tags=["iot", "medallion", "iceberg", "entrega-2"],
) as dag:
    ingest_task = PythonOperator(
        task_id="ingest_bronze_and_nosql",
        python_callable=task_ingest_bronze,
    )

    silver_task = BashOperator(
        task_id="transform_bronze_to_silver",
        bash_command="python -m iot_platform.jobs.bronze_to_silver",
    )

    gold_task = BashOperator(
        task_id="aggregate_silver_to_gold",
        bash_command="python -m iot_platform.jobs.silver_to_gold",
    )

    validate_task = BashOperator(
        task_id="validate_gold_outputs",
        bash_command="python -m iot_platform.jobs.validate_gold",
    )

    quality_task = BashOperator(
        task_id="run_data_quality_checks",
        bash_command="python -m iot_platform.quality.checks",
    )

    ingest_task >> silver_task >> gold_task >> validate_task >> quality_task
