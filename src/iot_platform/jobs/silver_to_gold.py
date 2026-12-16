"""Job Spark Silver -> Gold gravando tabelas analíticas Apache Iceberg no MinIO."""

from __future__ import annotations

import logging
import sys
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from iot_platform.config import Settings
from iot_platform.spark_session import build_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("iot_platform.silver_to_gold")


def _status_kpi_columns() -> list[Column]:
    """Colunas compartilhadas de contagem por status e taxa percentual de anomalias."""
    total_col = F.count(F.lit(1)).alias("total_readings")
    warning_col = F.sum(F.when(F.col("status") == "warning", 1).otherwise(0)).alias("warning_count")
    critical_col = F.sum(F.when(F.col("status") == "critical", 1).otherwise(0)).alias(
        "critical_count"
    )
    ok_col = F.sum(F.when(F.col("status") == "ok", 1).otherwise(0)).alias("ok_count")
    anomaly_rate_col = F.round(
        (
            F.sum(F.when(F.col("status").isin("warning", "critical"), 1).otherwise(0))
            * F.lit(100.0)
        )
        / F.count(F.lit(1)),
        2,
    ).alias("anomaly_rate_pct")
    return [total_col, ok_col, warning_col, critical_col, anomaly_rate_col]


def aggregate_machine_hourly_metrics(silver_df: DataFrame) -> DataFrame:
    """Agrega leituras da Silver por hora, linha, máquina e tipo de sensor."""
    return (
        silver_df.withColumn("bucket_hour", F.date_trunc("hour", F.col("event_ts")))
        .groupBy("bucket_hour", "line_id", "machine_id", "sensor_type", "unit")
        .agg(
            F.round(F.avg("value"), 3).alias("avg_value"),
            F.round(F.min("value"), 3).alias("min_value"),
            F.round(F.max("value"), 3).alias("max_value"),
            *_status_kpi_columns(),
        )
        .withColumn("updated_at", F.current_timestamp())
    )


def aggregate_line_daily_summary(silver_df: DataFrame) -> DataFrame:
    """Consolida resumo diário de saúde operacional por linha de produção."""
    return (
        silver_df.withColumn("bucket_date", F.to_date(F.col("event_ts")))
        .groupBy("bucket_date", "line_id")
        .agg(
            F.countDistinct("machine_id").alias("active_machines"),
            F.countDistinct("sensor_id").alias("active_sensors"),
            *_status_kpi_columns(),
        )
        .withColumn("updated_at", F.current_timestamp())
    )


def write_gold_tables(
    spark: SparkSession, silver_df: DataFrame, catalog: str
) -> dict[str, int]:
    """Grava tabelas analíticas na camada Gold em Apache Iceberg de forma atômica."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.gold")

    machine_table = f"{catalog}.gold.machine_hourly_metrics"
    line_table = f"{catalog}.gold.line_daily_summary"

    machine_df = aggregate_machine_hourly_metrics(silver_df)
    line_df = aggregate_line_daily_summary(silver_df)

    machine_df.writeTo(machine_table).using("iceberg").createOrReplace()
    line_df.writeTo(line_table).using("iceberg").createOrReplace()

    return {
        "machine_hourly_rows": spark.table(machine_table).count(),
        "line_daily_rows": spark.table(line_table).count(),
    }


def run_gold_analytics_queries(spark: SparkSession, catalog: str) -> dict[str, list[dict[str, Any]]]:
    """Executa consultas SQL analíticas demonstrativas sobre a camada Gold."""
    top_anomalies = spark.sql(
        f"""
        SELECT machine_id,
               sensor_type,
               SUM(total_readings) AS leituras,
               SUM(warning_count + critical_count) AS anomalias,
               ROUND(SUM(warning_count + critical_count) * 100.0 / SUM(total_readings), 2) AS taxa_anomalia_pct
        FROM {catalog}.gold.machine_hourly_metrics
        GROUP BY machine_id, sensor_type
        ORDER BY taxa_anomalia_pct DESC, machine_id ASC
        """
    ).collect()

    line_summary = spark.sql(
        f"""
        SELECT bucket_date,
               line_id,
               active_machines,
               active_sensors,
               total_readings,
               anomaly_rate_pct
        FROM {catalog}.gold.line_daily_summary
        ORDER BY bucket_date DESC, line_id ASC
        """
    ).collect()

    return {
        "top_anomalies_by_machine": [row.asDict() for row in top_anomalies],
        "line_daily_summary": [row.asDict() for row in line_summary],
    }


def run_silver_to_gold(settings: Settings | None = None) -> dict[str, Any]:
    """Executa o pipeline completo Silver -> Gold e roda consultas analíticas."""
    resolved = settings or Settings()
    spark = build_spark_session("iot-silver-to-gold", resolved)
    spark.sparkContext.setLogLevel("WARN")

    try:
        catalog = resolved.iceberg_catalog
        silver_df = spark.table(f"{catalog}.silver.sensor_readings")
        counts = write_gold_tables(spark, silver_df, catalog)
        analytics = run_gold_analytics_queries(spark, catalog)

        summary = {
            **counts,
            "top_anomalies_count": len(analytics["top_anomalies_by_machine"]),
            "line_summary_count": len(analytics["line_daily_summary"]),
            "top_anomalies_preview": analytics["top_anomalies_by_machine"][:3],
        }
        logger.info("Pipeline Silver -> Gold concluido: %s", summary)
        return summary
    finally:
        spark.stop()


def main() -> int:
    run_silver_to_gold()
    return 0


if __name__ == "__main__":
    sys.exit(main())
