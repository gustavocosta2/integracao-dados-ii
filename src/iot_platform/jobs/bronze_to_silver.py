"""Job Spark Bronze -> Silver gravando tabela Apache Iceberg no MinIO."""

from __future__ import annotations

import logging
import sys
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType

from iot_platform.config import Settings
from iot_platform.spark_session import build_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("iot_platform.bronze_to_silver")

VALID_STATUSES = ("ok", "warning", "critical")


def transform_bronze_df(raw_df: DataFrame) -> tuple[DataFrame, dict[str, int]]:
    """Limpa, tipa, valida qualidade e deduplica registros lidos da camada Bronze."""
    raw_count = raw_df.count()

    ingested_expr = (
        F.to_timestamp(F.col("_ingestion.ingested_at").cast(StringType()))
        if "_ingestion" in raw_df.columns
        else F.current_timestamp()
    )
    source_expr = (
        F.coalesce(F.col("_ingestion.source").cast(StringType()), F.lit("unknown"))
        if "_ingestion" in raw_df.columns
        else F.lit("unknown")
    )

    typed_df = raw_df.select(
        F.trim(F.col("reading_id").cast(StringType())).alias("reading_id"),
        F.trim(F.col("sensor_id").cast(StringType())).alias("sensor_id"),
        F.trim(F.col("machine_id").cast(StringType())).alias("machine_id"),
        F.trim(F.col("line_id").cast(StringType())).alias("line_id"),
        F.lower(F.trim(F.col("sensor_type").cast(StringType()))).alias("sensor_type"),
        F.col("value").cast(DoubleType()).alias("value"),
        F.trim(F.col("unit").cast(StringType())).alias("unit"),
        F.lower(F.trim(F.col("status").cast(StringType()))).alias("status"),
        F.to_timestamp(F.col("event_ts").cast(StringType())).alias("event_ts"),
        F.trim(F.col("batch_id").cast(StringType())).alias("batch_id"),
        ingested_expr.alias("ingested_at"),
        source_expr.alias("source"),
    )

    valid_df = typed_df.filter(
        F.col("reading_id").isNotNull()
        & (F.col("reading_id") != "")
        & F.col("sensor_id").isNotNull()
        & F.col("machine_id").isNotNull()
        & F.col("line_id").isNotNull()
        & F.col("value").isNotNull()
        & (~F.isnan(F.col("value")))
        & F.col("event_ts").isNotNull()
        & F.col("status").isin(*VALID_STATUSES)
    )
    valid_count = valid_df.count()

    dedup_window = Window.partitionBy("reading_id").orderBy(
        F.col("ingested_at").desc_nulls_last(),
        F.col("event_ts").desc(),
    )
    dedup_df = (
        valid_df.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("processed_at", F.current_timestamp())
    )
    dedup_count = dedup_df.count()

    metrics = {
        "raw_count": raw_count,
        "valid_count": valid_count,
        "invalid_dropped": raw_count - valid_count,
        "duplicates_dropped": valid_count - dedup_count,
        "silver_staged_count": dedup_count,
    }
    return dedup_df, metrics


def ensure_silver_table(spark: SparkSession, catalog: str) -> str:
    """Garante namespace e tabela Iceberg particionada por dia (Hidden Partitioning)."""
    table_fqn = f"{catalog}.silver.sensor_readings"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.silver")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table_fqn} (
            reading_id STRING,
            sensor_id STRING,
            machine_id STRING,
            line_id STRING,
            sensor_type STRING,
            value DOUBLE,
            unit STRING,
            status STRING,
            event_ts TIMESTAMP,
            batch_id STRING,
            ingested_at TIMESTAMP,
            source STRING,
            processed_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(event_ts))
        """
    )
    return table_fqn


def merge_into_silver(spark: SparkSession, silver_df: DataFrame, catalog: str) -> tuple[str, int, int]:
    """Executa MERGE INTO idempotente na tabela Iceberg e retorna contagem e snapshots."""
    table_fqn = ensure_silver_table(spark, catalog)
    silver_df.createOrReplaceTempView("staged_silver")

    spark.sql(
        f"""
        MERGE INTO {table_fqn} AS target
        USING staged_silver AS source
        ON target.reading_id = source.reading_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )

    total_silver = spark.table(table_fqn).count()
    snapshots_count = spark.sql(f"SELECT snapshot_id FROM {table_fqn}.snapshots").count()
    return table_fqn, total_silver, snapshots_count


def run_bronze_to_silver(settings: Settings | None = None) -> dict[str, Any]:
    """Executa o pipeline completo Bronze -> Silver no MinIO com Apache Iceberg."""
    resolved = settings or Settings()
    spark = build_spark_session("iot-bronze-to-silver", resolved)
    spark.sparkContext.setLogLevel("WARN")

    try:
        bronze_path = f"s3a://{resolved.minio_bucket}/bronze/sensors"
        raw_df = spark.read.option("recursiveFileLookup", "true").json(bronze_path)
        silver_df, metrics = transform_bronze_df(raw_df)
        table_fqn, total_silver, snapshots_count = merge_into_silver(
            spark, silver_df, resolved.iceberg_catalog
        )

        summary = {
            **metrics,
            "silver_table": table_fqn,
            "total_silver_rows": total_silver,
            "snapshots_count": snapshots_count,
        }
        logger.info("Pipeline Bronze -> Silver concluido: %s", summary)
        return summary
    finally:
        spark.stop()


def main() -> int:
    run_bronze_to_silver()
    return 0


if __name__ == "__main__":
    sys.exit(main())
