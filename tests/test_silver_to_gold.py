"""Testes do job Spark Silver -> Gold e queries analíticas em Apache Iceberg."""

from __future__ import annotations

import os
import sys
from datetime import UTC, datetime

import pytest
from pyspark.sql import SparkSession

from iot_platform.jobs.silver_to_gold import (
    aggregate_line_daily_summary,
    aggregate_machine_hourly_metrics,
    run_gold_analytics_queries,
    run_silver_to_gold,
    write_gold_tables,
)
from iot_platform.spark_session import HADOOP_AWS_PACKAGE, ICEBERG_SPARK_PACKAGE


@pytest.fixture(scope="function")
def local_gold_spark(tmp_path_factory: pytest.TempPathFactory) -> SparkSession:
    """Cria SparkSession local com catálogo Iceberg temporário para testes da Gold."""
    warehouse_dir = tmp_path_factory.mktemp("gold_iceberg_warehouse")
    spark = (
        SparkSession.builder.appName("test-gold-iceberg")
        .master("local[2]")
        .config("spark.jars.packages", f"{ICEBERG_SPARK_PACKAGE},{HADOOP_AWS_PACKAGE}")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.local_gold", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local_gold.type", "hadoop")
        .config("spark.sql.catalog.local_gold.warehouse", str(warehouse_dir))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    yield spark
    spark.stop()


def _sample_silver_df(spark: SparkSession):
    rows = [
        (
            "r1",
            "S1",
            "M1",
            "L1",
            "temperatura",
            50.0,
            "C",
            "ok",
            datetime(2026, 12, 10, 10, 5, 0, tzinfo=UTC),
        ),
        (
            "r2",
            "S1",
            "M1",
            "L1",
            "temperatura",
            80.0,
            "C",
            "warning",
            datetime(2026, 12, 10, 10, 15, 0, tzinfo=UTC),
        ),
        (
            "r3",
            "S2",
            "M1",
            "L1",
            "vibracao",
            6.0,
            "mm/s",
            "critical",
            datetime(2026, 12, 10, 10, 20, 0, tzinfo=UTC),
        ),
        (
            "r4",
            "S5",
            "M3",
            "L2",
            "temperatura",
            45.0,
            "C",
            "ok",
            datetime(2026, 12, 10, 10, 25, 0, tzinfo=UTC),
        ),
    ]
    return spark.createDataFrame(
        rows,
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


def test_aggregate_machine_hourly_and_line_daily_kpis(local_gold_spark: SparkSession) -> None:
    silver_df = _sample_silver_df(local_gold_spark)

    machine_rows = {
        (r["machine_id"], r["sensor_type"]): r
        for r in aggregate_machine_hourly_metrics(silver_df).collect()
    }
    m1_temp = machine_rows[("M1", "temperatura")]
    assert m1_temp["total_readings"] == 2
    assert m1_temp["avg_value"] == 65.0
    assert m1_temp["min_value"] == 50.0
    assert m1_temp["max_value"] == 80.0
    assert m1_temp["ok_count"] == 1
    assert m1_temp["warning_count"] == 1
    assert m1_temp["critical_count"] == 0
    assert m1_temp["anomaly_rate_pct"] == 50.0

    m1_vib = machine_rows[("M1", "vibracao")]
    assert m1_vib["anomaly_rate_pct"] == 100.0

    line_rows = {r["line_id"]: r for r in aggregate_line_daily_summary(silver_df).collect()}
    assert line_rows["L1"]["active_machines"] == 1
    assert line_rows["L1"]["active_sensors"] == 2
    assert line_rows["L1"]["total_readings"] == 3
    assert line_rows["L1"]["anomaly_rate_pct"] == 66.67
    assert line_rows["L2"]["anomaly_rate_pct"] == 0.0


def test_write_gold_tables_is_idempotent_and_queryable(local_gold_spark: SparkSession) -> None:
    silver_df = _sample_silver_df(local_gold_spark)

    first = write_gold_tables(local_gold_spark, silver_df, "local_gold")
    second = write_gold_tables(local_gold_spark, silver_df, "local_gold")
    assert first == {"machine_hourly_rows": 3, "line_daily_rows": 2}
    assert second == first

    analytics = run_gold_analytics_queries(local_gold_spark, "local_gold")
    assert analytics["top_anomalies_by_machine"][0]["machine_id"] == "M1"
    assert analytics["top_anomalies_by_machine"][0]["taxa_anomalia_pct"] == 100.0
    assert len(analytics["line_daily_summary"]) == 2


@pytest.mark.skipif(
    os.getenv("RUN_INTEGRATION_TESTS", "0") != "1",
    reason="Defina RUN_INTEGRATION_TESTS=1 com MinIO e Silver ativos para validar Gold.",
)
def test_run_silver_to_gold_end_to_end_against_minio() -> None:
    first = run_silver_to_gold()
    second = run_silver_to_gold()
    assert first["machine_hourly_rows"] > 0
    assert first["line_daily_rows"] > 0
    assert second["machine_hourly_rows"] == first["machine_hourly_rows"]
    assert second["line_daily_rows"] == first["line_daily_rows"]
