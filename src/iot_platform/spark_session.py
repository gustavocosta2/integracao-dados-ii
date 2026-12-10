"""Fábrica de SparkSession configurada para Apache Iceberg e MinIO (S3A)."""

from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession

from iot_platform.config import Settings

ICEBERG_SPARK_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0"
HADOOP_AWS_PACKAGE = "org.apache.hadoop:hadoop-aws:3.4.1"


def build_spark_conf_dict(settings: Settings) -> dict[str, str]:
    """Monta o mapa de configurações Spark para Iceberg (HadoopCatalog) + MinIO."""
    catalog = settings.iceberg_catalog
    warehouse = f"s3a://{settings.minio_bucket}/warehouse"
    ssl_enabled = "true" if settings.minio_endpoint.startswith("https://") else "false"

    return {
        "spark.jars.packages": f"{ICEBERG_SPARK_PACKAGE},{HADOOP_AWS_PACKAGE}",
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        f"spark.sql.catalog.{catalog}": "org.apache.iceberg.spark.SparkCatalog",
        f"spark.sql.catalog.{catalog}.type": "hadoop",
        f"spark.sql.catalog.{catalog}.warehouse": warehouse,
        "spark.sql.defaultCatalog": catalog,
        "spark.hadoop.fs.s3a.endpoint": settings.minio_endpoint,
        "spark.hadoop.fs.s3a.access.key": settings.minio_access_key,
        "spark.hadoop.fs.s3a.secret.key": settings.minio_secret_key,
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": ssl_enabled,
        "spark.hadoop.fs.s3a.aws.credentials.provider": (
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        ),
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"),
        "spark.driver.memory": os.getenv("SPARK_DRIVER_MEMORY", "768m"),
        "spark.ui.showConsoleProgress": "false",
        "spark.pyspark.python": sys.executable,
        "spark.pyspark.driver.python": sys.executable,
        "spark.executorEnv.PYSPARK_PYTHON": sys.executable,
    }


def build_spark_session(app_name: str, settings: Settings | None = None) -> SparkSession:
    """Cria uma SparkSession local ou conectada ao cluster configurada para Iceberg + MinIO."""
    resolved = settings or Settings()
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    conf = build_spark_conf_dict(resolved)
    builder = SparkSession.builder.appName(app_name).master(resolved.spark_master)
    for key, value in conf.items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    # Garante configuracoes S3A mesmo quando o SparkContext ja foi inicializado antes no processo
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    for key, value in conf.items():
        if key.startswith("spark.hadoop."):
            hadoop_conf.set(key.removeprefix("spark.hadoop."), value)
    return spark
