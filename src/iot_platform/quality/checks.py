"""Suite de qualidade de dados para as camadas Bronze, Silver e Gold."""

from __future__ import annotations

import logging
import sys
from dataclasses import dataclass, field
from typing import Any

from pyspark.sql import SparkSession

from iot_platform.config import Settings
from iot_platform.spark_session import build_spark_session
from iot_platform.storage.bronze_minio import BronzeMinioRepository

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("iot_platform.quality")

REQUIRED_BRONZE_KEYS = {
    "reading_id",
    "sensor_id",
    "machine_id",
    "line_id",
    "sensor_type",
    "value",
    "unit",
    "status",
    "event_ts",
    "batch_id",
    "_ingestion",
}


class DataQualityError(ValueError):
    """Erro levantado quando um ou mais checks de qualidade falham."""


@dataclass(frozen=True)
class QualityCheckResult:
    """Resultado individual de uma regra de qualidade de dados."""

    name: str
    layer: str
    passed: bool
    detail: str
    metrics: dict[str, Any] = field(default_factory=dict)


def check_bronze_quality(
    bronze_repo: BronzeMinioRepository,
    min_objects: int = 1,
    sample_limit: int = 5,
) -> list[QualityCheckResult]:
    """Verifica existência de arquivos e contrato JSONL na camada Bronze."""
    keys = bronze_repo.list_objects("bronze/sensors/")
    non_empty_ok = len(keys) >= min_objects
    results = [
        QualityCheckResult(
            name="bronze_objects_present",
            layer="bronze",
            passed=non_empty_ok,
            detail=f"Objetos encontrados: {len(keys)} (mínimo {min_objects}).",
            metrics={"object_count": len(keys)},
        )
    ]

    if not keys:
        results.append(
            QualityCheckResult(
                name="bronze_contract_fields",
                layer="bronze",
                passed=False,
                detail="Nenhum objeto disponível na Bronze para validar contrato.",
                metrics={"sampled_objects": 0, "invalid_records": 0},
            )
        )
        return results

    sampled_keys = sorted(keys)[-sample_limit:]
    total_records = 0
    invalid_records = 0
    for key in sampled_keys:
        records = bronze_repo.read_jsonl(key)
        if not records:
            invalid_records += 1
            continue
        for row in records:
            total_records += 1
            if not REQUIRED_BRONZE_KEYS.issubset(row.keys()):
                invalid_records += 1

    contract_ok = total_records > 0 and invalid_records == 0
    results.append(
        QualityCheckResult(
            name="bronze_contract_fields",
            layer="bronze",
            passed=contract_ok,
            detail=(
                f"Registros amostrados: {total_records}, "
                f"registros inválidos: {invalid_records}."
            ),
            metrics={
                "sampled_objects": len(sampled_keys),
                "total_records": total_records,
                "invalid_records": invalid_records,
            },
        )
    )
    return results


def check_silver_quality(spark: SparkSession, catalog: str) -> list[QualityCheckResult]:
    """Valida não nulidade, unicidade, domínio e valores numéricos na camada Silver."""
    silver_table = f"{catalog}.silver.sensor_readings"
    if not spark.catalog.tableExists(silver_table):
        return [
            QualityCheckResult(
                name="silver_table_exists",
                layer="silver",
                passed=False,
                detail=f"Tabela '{silver_table}' não encontrada.",
            )
        ]

    stats = spark.sql(
        f"""
        SELECT
            COUNT(*) AS total_rows,
            COUNT(DISTINCT reading_id) AS distinct_ids,
            SUM(CASE WHEN reading_id IS NULL OR sensor_id IS NULL OR machine_id IS NULL
                          OR line_id IS NULL OR sensor_type IS NULL OR value IS NULL
                          OR status IS NULL OR event_ts IS NULL
                     THEN 1 ELSE 0 END) AS null_keys,
            SUM(CASE WHEN status NOT IN ('ok', 'warning', 'critical')
                          OR sensor_type NOT IN ('temperatura', 'vibracao', 'pressao')
                     THEN 1 ELSE 0 END) AS invalid_domain,
            SUM(CASE WHEN isnan(value) OR value < 0 THEN 1 ELSE 0 END) AS invalid_values
        FROM {silver_table}
        """
    ).collect()[0]

    total_rows = int(stats["total_rows"] or 0)
    distinct_ids = int(stats["distinct_ids"] or 0)
    null_keys = int(stats["null_keys"] or 0)
    invalid_domain = int(stats["invalid_domain"] or 0)
    invalid_values = int(stats["invalid_values"] or 0)

    return [
        QualityCheckResult(
            name="silver_non_empty",
            layer="silver",
            passed=total_rows > 0,
            detail=f"Linhas na Silver: {total_rows}.",
            metrics={"total_rows": total_rows},
        ),
        QualityCheckResult(
            name="silver_no_null_keys",
            layer="silver",
            passed=null_keys == 0,
            detail=f"Campos obrigatórios nulos: {null_keys}.",
            metrics={"null_keys": null_keys},
        ),
        QualityCheckResult(
            name="silver_unique_reading_id",
            layer="silver",
            passed=total_rows == distinct_ids,
            detail=f"Linhas: {total_rows}, reading_id distintos: {distinct_ids}.",
            metrics={"total_rows": total_rows, "distinct_ids": distinct_ids},
        ),
        QualityCheckResult(
            name="silver_valid_domain_and_values",
            layer="silver",
            passed=(invalid_domain == 0 and invalid_values == 0),
            detail=f"Domínios inválidos: {invalid_domain}, valores inválidos: {invalid_values}.",
            metrics={"invalid_domain": invalid_domain, "invalid_values": invalid_values},
        ),
    ]


def check_gold_quality(spark: SparkSession, catalog: str) -> list[QualityCheckResult]:
    """Valida existência, não nulidade e consistência matemática dos KPIs na camada Gold."""
    machine_table = f"{catalog}.gold.machine_hourly_metrics"
    line_table = f"{catalog}.gold.line_daily_summary"
    results: list[QualityCheckResult] = []

    for name, table in [
        ("gold_machine_table_exists", machine_table),
        ("gold_line_table_exists", line_table),
    ]:
        if not spark.catalog.tableExists(table):
            results.append(
                QualityCheckResult(
                    name=name,
                    layer="gold",
                    passed=False,
                    detail=f"Tabela '{table}' não encontrada.",
                )
            )
    if results:
        return results

    m_stats = spark.sql(
        f"""
        SELECT
            COUNT(*) AS total_rows,
            SUM(CASE WHEN total_readings <= 0
                          OR (ok_count + warning_count + critical_count) != total_readings
                          OR min_value > avg_value OR avg_value > max_value
                          OR anomaly_rate_pct < 0 OR anomaly_rate_pct > 100
                     THEN 1 ELSE 0 END) AS invalid_rows
        FROM {machine_table}
        """
    ).collect()[0]

    l_stats = spark.sql(
        f"""
        SELECT
            COUNT(*) AS total_rows,
            SUM(CASE WHEN active_machines <= 0 OR active_sensors <= 0
                          OR total_readings <= 0
                          OR (ok_count + warning_count + critical_count) != total_readings
                          OR anomaly_rate_pct < 0 OR anomaly_rate_pct > 100
                     THEN 1 ELSE 0 END) AS invalid_rows
        FROM {line_table}
        """
    ).collect()[0]

    m_total = int(m_stats["total_rows"] or 0)
    m_invalid = int(m_stats["invalid_rows"] or 0)
    l_total = int(l_stats["total_rows"] or 0)
    l_invalid = int(l_stats["invalid_rows"] or 0)

    return [
        QualityCheckResult(
            name="gold_machine_metrics_consistent",
            layer="gold",
            passed=(m_total > 0 and m_invalid == 0),
            detail=f"Linhas em {machine_table}: {m_total}, inconsistentes: {m_invalid}.",
            metrics={"total_rows": m_total, "invalid_rows": m_invalid},
        ),
        QualityCheckResult(
            name="gold_line_summary_consistent",
            layer="gold",
            passed=(l_total > 0 and l_invalid == 0),
            detail=f"Linhas em {line_table}: {l_total}, inconsistentes: {l_invalid}.",
            metrics={"total_rows": l_total, "invalid_rows": l_invalid},
        ),
    ]


def evaluate_all_quality_checks(
    spark: SparkSession,
    bronze_repo: BronzeMinioRepository,
    catalog: str,
) -> dict[str, Any]:
    """Executa os checks das três camadas Medalhão e consolida o relatório."""
    results = [
        *check_bronze_quality(bronze_repo),
        *check_silver_quality(spark, catalog),
        *check_gold_quality(spark, catalog),
    ]
    failed = [item for item in results if not item.passed]
    return {
        "passed": len(failed) == 0,
        "total_checks": len(results),
        "failed_count": len(failed),
        "failed_names": [item.name for item in failed],
        "results": [
            {
                "name": item.name,
                "layer": item.layer,
                "passed": item.passed,
                "detail": item.detail,
                "metrics": item.metrics,
            }
            for item in results
        ],
    }


def run_all_quality_checks(
    settings: Settings | None = None,
    raise_on_failure: bool = True,
) -> dict[str, Any]:
    """Abre sessão Spark e valida Bronze (MinIO), Silver e Gold (Iceberg)."""
    resolved = settings or Settings()
    bronze_repo = BronzeMinioRepository(
        endpoint_url=resolved.minio_endpoint,
        access_key=resolved.minio_access_key,
        secret_key=resolved.minio_secret_key,
        bucket=resolved.minio_bucket,
    )
    spark = build_spark_session("iot-data-quality", resolved)
    spark.sparkContext.setLogLevel("WARN")
    try:
        report = evaluate_all_quality_checks(spark, bronze_repo, resolved.iceberg_catalog)
    finally:
        spark.stop()

    logger.info(
        "Relatorio Data Quality: passed=%s total=%d failed=%d (%s)",
        report["passed"],
        report["total_checks"],
        report["failed_count"],
        report["failed_names"],
    )
    if raise_on_failure and not report["passed"]:
        raise DataQualityError(
            f"Falha nos checks de qualidade de dados: {report['failed_names']}"
        )
    return report


def main() -> int:
    run_all_quality_checks(raise_on_failure=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
