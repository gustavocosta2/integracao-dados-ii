"""Validação automatizada de qualidade sobre as tabelas finais da camada Gold."""

from __future__ import annotations

import logging
import sys
from typing import Any

from pyspark.sql import SparkSession

from iot_platform.config import Settings
from iot_platform.spark_session import build_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("iot_platform.validate_gold")


def validate_gold_tables(spark: SparkSession, catalog: str) -> dict[str, Any]:
    """Verifica existência de dados e integridade dos KPIs nas tabelas Gold."""
    machine_table = f"{catalog}.gold.machine_hourly_metrics"
    line_table = f"{catalog}.gold.line_daily_summary"

    machine_rows = spark.table(machine_table).count()
    line_rows = spark.table(line_table).count()

    if machine_rows == 0:
        raise ValueError(f"Tabela Gold '{machine_table}' está vazia.")
    if line_rows == 0:
        raise ValueError(f"Tabela Gold '{line_table}' está vazia.")

    invalid_rates = spark.sql(
        f"""
        SELECT COUNT(*) AS qtd
        FROM {machine_table}
        WHERE anomaly_rate_pct < 0 OR anomaly_rate_pct > 100 OR total_readings <= 0
        """
    ).collect()[0]["qtd"]

    if invalid_rates > 0:
        raise ValueError(f"Encontrados {invalid_rates} registros com KPIs inválidos na Gold.")

    return {
        "machine_hourly_rows": machine_rows,
        "line_daily_rows": line_rows,
        "invalid_rates": invalid_rates,
        "status": "ok",
    }


def run_gold_validation(settings: Settings | None = None) -> dict[str, Any]:
    """Abre sessão Spark e valida as tabelas da camada Gold."""
    resolved = settings or Settings()
    spark = build_spark_session("iot-validate-gold", resolved)
    spark.sparkContext.setLogLevel("WARN")
    try:
        summary = validate_gold_tables(spark, resolved.iceberg_catalog)
        logger.info("Validacao da camada Gold aprovada: %s", summary)
        return summary
    finally:
        spark.stop()


def main() -> int:
    run_gold_validation()
    return 0


if __name__ == "__main__":
    sys.exit(main())
