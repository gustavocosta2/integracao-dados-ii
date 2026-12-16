"""Testes da DAG do Airflow, validacao Gold e helpers de orquestracao."""

from __future__ import annotations

import ast
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from iot_platform.jobs.silver_to_gold import write_gold_tables
from iot_platform.jobs.validate_gold import validate_gold_tables
from iot_platform.spark_session import HADOOP_AWS_PACKAGE, ICEBERG_SPARK_PACKAGE

DAG_PATH = Path(__file__).resolve().parent.parent / "dags" / "iot_medallion_pipeline.py"


def test_airflow_dag_syntax_and_dependencies() -> None:
    source = DAG_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source)
    assert tree is not None
    assert "iot_medallion_pipeline" in source
    assert "ingest_task >> silver_task >> gold_task >> validate_task >> quality_task" in source


def test_validate_gold_tables_passes_and_rejects_empty(tmp_path: Path) -> None:
    warehouse_dir = tmp_path / "validate_gold_wh"
    spark = (
        SparkSession.builder.appName("test-validate-gold")
        .master("local[2]")
        .config("spark.jars.packages", f"{ICEBERG_SPARK_PACKAGE},{HADOOP_AWS_PACKAGE}")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.val_gold", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.val_gold.type", "hadoop")
        .config("spark.sql.catalog.val_gold.warehouse", str(warehouse_dir))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        silver_df = spark.createDataFrame(
            [
                ("r1", "S1", "M1", "L1", "temperatura", 55.0, "C", "ok", datetime(2026, 12, 10, 10, 0, tzinfo=UTC)),
                ("r2", "S1", "M1", "L1", "temperatura", 79.0, "C", "warning", datetime(2026, 12, 10, 10, 10, tzinfo=UTC)),
                ("r3", "S5", "M3", "L2", "temperatura", 48.0, "C", "ok", datetime(2026, 12, 10, 10, 20, tzinfo=UTC)),
            ],
            schema=["reading_id", "sensor_id", "machine_id", "line_id", "sensor_type", "value", "unit", "status", "event_ts"],
        )
        write_gold_tables(spark, silver_df, "val_gold")
        summary = validate_gold_tables(spark, "val_gold")
        assert summary["status"] == "ok"
        assert summary["machine_hourly_rows"] == 2
        assert summary["line_daily_rows"] == 2

        # Regressao: tabela Gold vazia deve falhar a validacao
        spark.sql("DELETE FROM val_gold.gold.machine_hourly_metrics")
        with pytest.raises(ValueError, match="vazia"):
            validate_gold_tables(spark, "val_gold")
    finally:
        spark.stop()
