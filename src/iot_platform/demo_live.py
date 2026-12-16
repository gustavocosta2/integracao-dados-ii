"""Orquestrador único de demonstração ao vivo ponta a ponta (Entregas 1, 2 e 3)."""

from __future__ import annotations

import argparse
import logging
import sys
import uuid
from typing import Any

from iot_platform.config import Settings
from iot_platform.jobs.bronze_to_silver import run_bronze_to_silver
from iot_platform.jobs.silver_to_gold import run_silver_to_gold
from iot_platform.quality.checks import run_all_quality_checks
from iot_platform.streaming.consumer import consume_streaming_batch
from iot_platform.streaming.kafka_admin import ensure_kafka_topics
from iot_platform.streaming.producer import run_streaming_producer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("iot_platform.demo_live")


def run_live_demo(
    count_per_sensor: int = 4,
    seed: int = 42,
    anomaly_rate: float = 0.35,
    interval_seconds: float = 0.05,
    inject_fault: bool = True,
    settings: Settings | None = None,
    ensure_topics_fn: Any = ensure_kafka_topics,
    produce_fn: Any = run_streaming_producer,
    consume_fn: Any = consume_streaming_batch,
    silver_fn: Any = run_bronze_to_silver,
    gold_fn: Any = run_silver_to_gold,
    quality_fn: Any = run_all_quality_checks,
) -> dict[str, Any]:
    """Executa uma demonstração completa: Kafka -> Bronze/NoSQL -> Silver -> Gold -> Quality."""
    resolved = settings or Settings()
    demo_prefix = f"demo_{uuid.uuid4().hex[:6]}"
    demo_group = f"demo_group_{uuid.uuid4().hex[:6]}"

    logger.info("[1/6] Garantindo tópicos no Apache Kafka (%s)...", resolved.kafka_bootstrap_servers)
    topics_summary = ensure_topics_fn(resolved)

    logger.info(
        "[2/6] Publicando eventos IoT em streaming em '%s' (injecao_falha_dlq=%s)...",
        resolved.kafka_topic_raw,
        inject_fault,
    )
    producer_summary = produce_fn(
        count_per_sensor=count_per_sensor,
        seed=seed,
        anomaly_rate=anomaly_rate,
        rounds=1,
        interval_seconds=interval_seconds,
        batch_prefix=demo_prefix,
        inject_invalid=inject_fault,
        settings=resolved,
    )

    logger.info("[3/6] Consumindo stream, detectando anomalias e gravando em Bronze + NoSQL...")
    consumer_summary = consume_fn(
        max_messages=200,
        timeout_ms=3000,
        group_id=demo_group,
        auto_offset_reset="earliest",
        persist_storage=True,
        consecutive_threshold=2,
        settings=resolved,
    )

    logger.info("[4/6] Executando Spark Bronze -> Silver (Apache Iceberg)...")
    silver_summary = silver_fn(resolved)

    logger.info("[5/6] Executando Spark Silver -> Gold (KPIs Iceberg)...")
    gold_summary = gold_fn(resolved)

    logger.info("[6/6] Executando suíte de Data Quality nas 3 camadas...")
    quality_summary = quality_fn(resolved, raise_on_failure=True)

    summary = {
        "demo_prefix": demo_prefix,
        "kafka_topics": topics_summary.get("topics", []),
        "stream_published": producer_summary.get("published_count", 0),
        "stream_dlq": producer_summary.get("dlq_count", 0),
        "stream_consumed": consumer_summary.get("valid_count", 0),
        "stream_alerts": consumer_summary.get("alerts_count", 0),
        "stream_escalated_alerts": consumer_summary.get("escalated_alerts_count", 0),
        "silver_rows": silver_summary.get("silver_total_rows", 0),
        "gold_machine_rows": gold_summary.get("machine_hourly_rows", 0),
        "gold_line_rows": gold_summary.get("line_daily_rows", 0),
        "quality_passed": quality_summary.get("passed", False),
        "quality_checks": quality_summary.get("total_checks", 0),
        "interfaces": {
            "minio": "http://localhost:9001",
            "neo4j": "http://localhost:7474",
            "spark": "http://localhost:18080",
            "airflow": "http://localhost:18082",
            "streamlit": "http://localhost:8501",
        },
    }
    logger.info("Demonstração ao vivo concluída com sucesso: %s", summary)
    return summary


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Executa demonstração ao vivo completa da Plataforma IoT."
    )
    parser.add_argument("--count", type=int, default=4, help="Leituras por sensor na demonstração.")
    parser.add_argument("--seed", type=int, default=42, help="Semente aleatória.")
    parser.add_argument("--anomaly-rate", type=float, default=0.35, help="Taxa de anomalias (0..1).")
    parser.add_argument("--interval", type=float, default=0.05, help="Intervalo entre eventos (s).")
    parser.add_argument(
        "--no-inject-fault",
        action="store_true",
        help="Desabilita a injeção proposital de 1 payload inválido para a DLQ.",
    )
    return parser.parse_args()


def main() -> int:
    args = _parse_args()
    run_live_demo(
        count_per_sensor=args.count,
        seed=args.seed,
        anomaly_rate=args.anomaly_rate,
        interval_seconds=args.interval,
        inject_fault=not args.no_inject_fault,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
