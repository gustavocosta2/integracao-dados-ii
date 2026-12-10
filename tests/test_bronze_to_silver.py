"""Testes do job Spark Bronze -> Silver (limpeza, deduplicacao, Iceberg e Time Travel)."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from iot_platform.jobs.bronze_to_silver import (
    merge_into_silver,
    run_bronze_to_silver,
    transform_bronze_df,
)
from iot_platform.spark_session import HADOOP_AWS_PACKAGE, ICEBERG_SPARK_PACKAGE


@pytest.fixture(scope="function")
def local_iceberg_spark(tmp_path_factory: pytest.TempPathFactory) -> SparkSession:
    """Cria uma SparkSession local com catálogo Iceberg em pasta temporária."""
    warehouse_dir = tmp_path_factory.mktemp("iceberg_warehouse")
    spark = (
        SparkSession.builder.appName("test-silver-iceberg")
        .master("local[2]")
        .config("spark.jars.packages", f"{ICEBERG_SPARK_PACKAGE},{HADOOP_AWS_PACKAGE}")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.local_iot", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local_iot.type", "hadoop")
        .config("spark.sql.catalog.local_iot.warehouse", str(warehouse_dir))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    yield spark
    spark.stop()


def _write_sample_bronze_jsonl(path: Path) -> None:
    records = [
        # Registro valido
        {
            "reading_id": "b1_S1_0000",
            "sensor_id": "S1",
            "machine_id": "M1",
            "line_id": "L1",
            "sensor_type": " TEMPERATURA ",
            "value": 61.5,
            "unit": "C",
            "status": "OK",
            "event_ts": "2026-12-09T18:00:00Z",
            "batch_id": "b1",
            "_ingestion": {
                "batch_id": "b1",
                "ingested_at": "2026-12-09T18:00:01+00:00",
                "source": "iot-simulator",
            },
        },
        # Duplicata mais recente do mesmo reading_id (deve vencer na deduplicacao)
        {
            "reading_id": "b1_S1_0000",
            "sensor_id": "S1",
            "machine_id": "M1",
            "line_id": "L1",
            "sensor_type": "temperatura",
            "value": 62.0,
            "unit": "C",
            "status": "ok",
            "event_ts": "2026-12-09T18:00:00Z",
            "batch_id": "b1",
            "_ingestion": {
                "batch_id": "b1",
                "ingested_at": "2026-12-09T18:05:00+00:00",
                "source": "iot-simulator",
            },
        },
        # Registro invalido: status fora do dominio
        {
            "reading_id": "b1_S2_bad_status",
            "sensor_id": "S2",
            "machine_id": "M1",
            "line_id": "L1",
            "sensor_type": "vibracao",
            "value": 2.1,
            "unit": "mm/s",
            "status": "quebrado",
            "event_ts": "2026-12-09T18:00:10Z",
            "batch_id": "b1",
            "_ingestion": {
                "batch_id": "b1",
                "ingested_at": "2026-12-09T18:00:11+00:00",
                "source": "iot-simulator",
            },
        },
        # Registro invalido (regressao): value nulo
        {
            "reading_id": "b1_S2_null_val",
            "sensor_id": "S2",
            "machine_id": "M1",
            "line_id": "L1",
            "sensor_type": "vibracao",
            "value": None,
            "unit": "mm/s",
            "status": "ok",
            "event_ts": "2026-12-09T18:00:20Z",
            "batch_id": "b1",
            "_ingestion": {
                "batch_id": "b1",
                "ingested_at": "2026-12-09T18:00:21+00:00",
                "source": "iot-simulator",
            },
        },
    ]
    path.write_text("\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8")


def test_transform_deduplicates_cleans_and_drops_invalid_rows(
    local_iceberg_spark: SparkSession, tmp_path: Path
) -> None:
    jsonl_file = tmp_path / "sample.jsonl"
    _write_sample_bronze_jsonl(jsonl_file)

    raw_df = local_iceberg_spark.read.json(str(jsonl_file))
    silver_df, metrics = transform_bronze_df(raw_df)

    assert metrics["raw_count"] == 4
    assert metrics["invalid_dropped"] == 2
    assert metrics["duplicates_dropped"] == 1
    assert metrics["silver_staged_count"] == 1

    rows = silver_df.collect()
    assert len(rows) == 1
    assert rows[0]["reading_id"] == "b1_S1_0000"
    assert rows[0]["value"] == 62.0
    assert rows[0]["sensor_type"] == "temperatura"
    assert rows[0]["status"] == "ok"


def test_iceberg_merge_is_idempotent_and_supports_time_travel(
    local_iceberg_spark: SparkSession, tmp_path: Path
) -> None:
    jsonl_v1 = tmp_path / "v1.jsonl"
    _write_sample_bronze_jsonl(jsonl_v1)

    silver_v1, _ = transform_bronze_df(local_iceberg_spark.read.json(str(jsonl_v1)))
    table_fqn, total_1, snaps_1 = merge_into_silver(local_iceberg_spark, silver_v1, "local_iot")
    assert total_1 == 1
    assert snaps_1 >= 1

    # Reprocessar exatamente os mesmos dados nao pode duplicar linhas
    _, total_2, snaps_2 = merge_into_silver(local_iceberg_spark, silver_v1, "local_iot")
    assert total_2 == 1

    # Inserir segunda versao com nova leitura e validar Time Travel para o 1o snapshot
    jsonl_v2 = tmp_path / "v2.jsonl"
    jsonl_v2.write_text(
        json.dumps(
            {
                "reading_id": "b2_S3_0000",
                "sensor_id": "S3",
                "machine_id": "M2",
                "line_id": "L1",
                "sensor_type": "pressao",
                "value": 180.0,
                "unit": "bar",
                "status": "ok",
                "event_ts": "2026-12-09T19:00:00Z",
                "batch_id": "b2",
                "_ingestion": {
                    "batch_id": "b2",
                    "ingested_at": "2026-12-09T19:00:01+00:00",
                    "source": "iot-simulator",
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )
    silver_v2, _ = transform_bronze_df(local_iceberg_spark.read.json(str(jsonl_v2)))
    _, total_3, snaps_3 = merge_into_silver(local_iceberg_spark, silver_v2, "local_iot")
    assert total_3 == 2
    assert snaps_3 > snaps_2

    first_snapshot_id = local_iceberg_spark.sql(
        f"SELECT snapshot_id FROM {table_fqn}.snapshots ORDER BY committed_at ASC LIMIT 1"
    ).collect()[0]["snapshot_id"]
    historical_count = local_iceberg_spark.sql(
        f"SELECT * FROM {table_fqn} VERSION AS OF {first_snapshot_id}"
    ).count()
    assert historical_count == 1


@pytest.mark.skipif(
    os.getenv("RUN_INTEGRATION_TESTS", "0") != "1",
    reason="Defina RUN_INTEGRATION_TESTS=1 com MinIO ativo para validar Bronze -> Silver.",
)
def test_run_bronze_to_silver_end_to_end_against_minio() -> None:
    first = run_bronze_to_silver()
    second = run_bronze_to_silver()
    assert first["total_silver_rows"] > 0
    assert second["total_silver_rows"] == first["total_silver_rows"]
    assert second["snapshots_count"] >= 1
