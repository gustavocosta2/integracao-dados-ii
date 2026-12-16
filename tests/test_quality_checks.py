"""Testes de qualidade de dados nas camadas Bronze, Silver e Gold."""

from __future__ import annotations

import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession

from iot_platform.jobs.silver_to_gold import write_gold_tables
from iot_platform.quality.checks import (
    check_bronze_quality,
    check_gold_quality,
    check_silver_quality,
    evaluate_all_quality_checks,
    run_all_quality_checks,
)
from iot_platform.spark_session import HADOOP_AWS_PACKAGE, ICEBERG_SPARK_PACKAGE


class _FakeBronzeRepo:
    def __init__(self, payloads_by_key: dict[str, list[dict[str, Any]]]) -> None:
        self.payloads_by_key = payloads_by_key

    def list_objects(self, prefix: str = "bronze/sensors/") -> list[str]:
        return [k for k in self.payloads_by_key if k.startswith(prefix)]

    def read_jsonl(self, object_key: str) -> list[dict[str, Any]]:
        return self.payloads_by_key[object_key]


def _make_spark(tmp_path: Path, catalog: str) -> SparkSession:
    warehouse_dir = tmp_path / f"{catalog}_wh"
    spark = (
        SparkSession.builder.appName(f"test-{catalog}")
        .master("local[2]")
        .config("spark.jars.packages", f"{ICEBERG_SPARK_PACKAGE},{HADOOP_AWS_PACKAGE}")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{catalog}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{catalog}.type", "hadoop")
        .config(f"spark.sql.catalog.{catalog}.warehouse", str(warehouse_dir))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def test_bronze_quality_passes_valid_and_detects_missing_keys() -> None:
    valid_row = {
        "reading_id": "r1",
        "sensor_id": "S1",
        "machine_id": "M1",
        "line_id": "L1",
        "sensor_type": "temperatura",
        "value": 55.0,
        "unit": "C",
        "status": "ok",
        "event_ts": "2026-12-16T12:00:00Z",
        "batch_id": "b1",
        "_ingestion": {"batch_id": "b1"},
    }
    valid_repo = _FakeBronzeRepo({"bronze/sensors/sample.jsonl": [valid_row]})
    assert all(item.passed for item in check_bronze_quality(valid_repo))

    broken_row = {"reading_id": "r2", "sensor_id": "S1"}
    broken_repo = _FakeBronzeRepo({"bronze/sensors/broken.jsonl": [broken_row]})
    broken_results = {item.name: item for item in check_bronze_quality(broken_repo)}
    assert broken_results["bronze_objects_present"].passed is True
    assert broken_results["bronze_contract_fields"].passed is False


def test_silver_and_gold_quality_checks_and_regression(tmp_path: Path) -> None:
    catalog = "dq_local"
    spark = _make_spark(tmp_path, catalog)
    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.silver")
        silver_df = spark.createDataFrame(
            [
                ("r1", "S1", "M1", "L1", "temperatura", 55.0, "C", "ok", datetime(2026, 12, 16, 12, 0, tzinfo=UTC)),
                ("r2", "S2", "M1", "L1", "vibracao", 5.2, "mm/s", "warning", datetime(2026, 12, 16, 12, 10, tzinfo=UTC)),
                ("r3", "S5", "M3", "L2", "temperatura", 92.0, "C", "critical", datetime(2026, 12, 16, 12, 20, tzinfo=UTC)),
            ],
            schema=[
                "reading_id",
                "sensor_id",
                "machine_id",
                "line_id",
                "sensor_type",
                "value",
                "unit",
                "status",
                "event_ts",
            ],
        )
        silver_df.writeTo(f"{catalog}.silver.sensor_readings").using("iceberg").createOrReplace()
        write_gold_tables(spark, silver_df, catalog)

        bronze_repo = _FakeBronzeRepo(
            {
                "bronze/sensors/valid.jsonl": [
                    {
                        "reading_id": "r1",
                        "sensor_id": "S1",
                        "machine_id": "M1",
                        "line_id": "L1",
                        "sensor_type": "temperatura",
                        "value": 55.0,
                        "unit": "C",
                        "status": "ok",
                        "event_ts": "2026-12-16T12:00:00Z",
                        "batch_id": "b1",
                        "_ingestion": {"batch_id": "b1"},
                    }
                ]
            }
        )

        report = evaluate_all_quality_checks(spark, bronze_repo, catalog)
        assert report["passed"] is True
        assert report["total_checks"] == 8
        assert report["failed_count"] == 0

        # Regressao: inserir registro duplicado na Silver deve falhar check_silver_unique_reading_id
        dup_df = silver_df.limit(1)
        dup_df.writeTo(f"{catalog}.silver.sensor_readings").append()
        silver_results = {item.name: item for item in check_silver_quality(spark, catalog)}
        assert silver_results["silver_unique_reading_id"].passed is False

        # Regressao: corromper soma na Gold deve falhar check_gold_quality
        spark.sql(
            f"UPDATE {catalog}.gold.machine_hourly_metrics SET total_readings = total_readings + 10"
        )
        gold_results = {item.name: item for item in check_gold_quality(spark, catalog)}
        assert gold_results["gold_machine_metrics_consistent"].passed is False
    finally:
        spark.stop()


@pytest.mark.skipif(
    os.getenv("RUN_INTEGRATION_TESTS", "0") != "1",
    reason="Defina RUN_INTEGRATION_TESTS=1 com MinIO/Iceberg populados para validar Data Quality.",
)
def test_run_all_quality_checks_integration() -> None:
    report = run_all_quality_checks(raise_on_failure=True)
    assert report["passed"] is True
    assert report["failed_count"] == 0
    assert report["total_checks"] == 8
