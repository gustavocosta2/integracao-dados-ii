"""Verificação inicial: lê a camada Bronze do MinIO via Spark e cria namespaces Iceberg."""

from __future__ import annotations

import logging
import sys

from iot_platform.config import Settings
from iot_platform.spark_session import build_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("iot_platform.spark_check")


def inspect_bronze_with_spark(settings: Settings | None = None) -> dict[str, int]:
    """Lê arquivos JSONL da Bronze via S3A e garante os namespaces Silver/Gold no Iceberg."""
    resolved = settings or Settings()
    spark = build_spark_session("iot-check-bronze", resolved)
    spark.sparkContext.setLogLevel("WARN")

    try:
        catalog = resolved.iceberg_catalog
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.silver")
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.gold")

        bronze_path = f"s3a://{resolved.minio_bucket}/bronze/sensors"
        df = spark.read.option("recursiveFileLookup", "true").json(bronze_path)
        total = df.count()
        logger.info("Registros lidos da Bronze via Spark: %d", total)

        by_status = {
            row["status"]: row["count"]
            for row in df.groupBy("status").count().collect()
        }
        logger.info("Distribuicao por status na Bronze: %s", by_status)
        return {"total_records": total, **{f"status_{k}": v for k, v in by_status.items()}}
    finally:
        spark.stop()


def main() -> int:
    summary = inspect_bronze_with_spark()
    logger.info("Verificacao Spark + Iceberg + MinIO concluida: %s", summary)
    return 0


if __name__ == "__main__":
    sys.exit(main())
