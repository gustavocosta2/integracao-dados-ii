"""Bootstrap idempotente e inspeção de tópicos Apache Kafka."""

from __future__ import annotations

import logging
import sys
from dataclasses import dataclass
from typing import Any

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from iot_platform.config import Settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("iot_platform.kafka_admin")


@dataclass(frozen=True)
class TopicSpec:
    """Especificação de criação de um tópico Kafka."""

    name: str
    num_partitions: int
    replication_factor: int = 1


def default_topic_specs(settings: Settings | None = None) -> list[TopicSpec]:
    """Retorna os tópicos oficiais da Entrega 3 com número de partições definido."""
    resolved = settings or Settings()
    return [
        TopicSpec(name=resolved.kafka_topic_raw, num_partitions=3),
        TopicSpec(name=resolved.kafka_topic_alerts, num_partitions=3),
        TopicSpec(name=resolved.kafka_topic_dlq, num_partitions=1),
    ]


def ensure_kafka_topics(
    settings: Settings | None = None,
    admin_client: Any | None = None,
    timeout_ms: int = 10000,
) -> dict[str, Any]:
    """Garante de forma idempotente a existência dos tópicos Kafka da plataforma."""
    resolved = settings or Settings()
    specs = default_topic_specs(resolved)
    owns_client = admin_client is None
    client = admin_client or KafkaAdminClient(
        bootstrap_servers=list(resolved.kafka_bootstrap_servers),
        request_timeout_ms=timeout_ms,
        client_id="iot-kafka-admin",
    )

    try:
        existing = set(client.list_topics())
        missing = [
            NewTopic(
                name=spec.name,
                num_partitions=spec.num_partitions,
                replication_factor=spec.replication_factor,
            )
            for spec in specs
            if spec.name not in existing
        ]

        created: list[str] = []
        if missing:
            try:
                client.create_topics(new_topics=missing, validate_only=False)
                created = [topic.name for topic in missing]
                logger.info("Tópicos Kafka criados: %s", created)
            except TopicAlreadyExistsError:
                logger.info("Tópicos Kafka já existiam durante criação concorrente.")

        topic_names = [spec.name for spec in specs]
        described = client.describe_topics(topic_names)
        partitions = {
            item["topic"]: len(item.get("partitions", []))
            for item in described
            if isinstance(item, dict) and "topic" in item
        }
        result = {
            "bootstrap_servers": list(resolved.kafka_bootstrap_servers),
            "created": created,
            "topics": topic_names,
            "partitions": partitions,
        }
        logger.info("Bootstrap Kafka concluído: %s", result)
        return result
    finally:
        if owns_client:
            client.close()


def main() -> int:
    ensure_kafka_topics()
    return 0


if __name__ == "__main__":
    sys.exit(main())
