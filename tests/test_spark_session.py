"""Testes da configuração Spark + Iceberg + MinIO (S3A)."""

from __future__ import annotations

import os
import sys

import pytest

from iot_platform.check_spark_bronze import inspect_bronze_with_spark
from iot_platform.config import Settings
from iot_platform.spark_session import build_spark_conf_dict


def test_spark_conf_contains_iceberg_and_s3a_settings() -> None:
    settings = Settings(
        minio_endpoint="http://localhost:9000",
        minio_bucket="meu-lake",
        iceberg_catalog="iot",
    )
    conf = build_spark_conf_dict(settings)

    assert "iceberg-spark-runtime-4.0_2.13" in conf["spark.jars.packages"]
    assert "hadoop-aws" in conf["spark.jars.packages"]
    assert conf["spark.sql.catalog.iot"] == "org.apache.iceberg.spark.SparkCatalog"
    assert conf["spark.sql.catalog.iot.type"] == "hadoop"
    assert conf["spark.sql.catalog.iot.warehouse"] == "s3a://meu-lake/warehouse"
    assert conf["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert conf["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "false"
    assert conf["spark.pyspark.python"] == sys.executable
    assert conf["spark.pyspark.driver.python"] == sys.executable


def test_spark_conf_respects_driver_memory_and_shuffle_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SPARK_DRIVER_MEMORY", "512m")
    monkeypatch.setenv("SPARK_SHUFFLE_PARTITIONS", "2")
    conf = build_spark_conf_dict(Settings())

    assert conf["spark.driver.memory"] == "512m"
    assert conf["spark.sql.shuffle.partitions"] == "2"


@pytest.mark.skipif(
    os.getenv("RUN_INTEGRATION_TESTS", "0") != "1",
    reason="Defina RUN_INTEGRATION_TESTS=1 com MinIO ativo para validar leitura Spark.",
)
def test_spark_reads_bronze_from_minio_and_creates_namespaces() -> None:
    summary = inspect_bronze_with_spark()
    assert summary["total_records"] > 0
