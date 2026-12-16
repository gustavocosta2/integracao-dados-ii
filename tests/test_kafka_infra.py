"""Testes unitários e de integração da infraestrutura Apache Kafka (Entrega 3)."""

from __future__ import annotations

import os
from typing import Any

import pytest

from iot_platform.config import Settings
from iot_platform.streaming.kafka_admin import default_topic_specs, ensure_kafka_topics


class _FakeKafkaAdminClient:
    def __init__(self, initial_topics: list[str] | None = None) -> None:
        self._topics: dict[str, int] = {name: 3 for name in (initial_topics or [])}
        self.created_batches: list[list[str]] = []
        self.closed = False

    def list_topics(self) -> list[str]:
        return list(self._topics.keys())

    def create_topics(self, new_topics: list[Any], validate_only: bool = False) -> None:
        del validate_only
        batch: list[str] = []
        for topic in new_topics:
            self._topics[topic.name] = topic.num_partitions
            batch.append(topic.name)
        self.created_batches.append(batch)

    def describe_topics(self, topics: list[str]) -> list[dict[str, Any]]:
        return [
            {"topic": name, "partitions": [{"partition": i} for i in range(self._topics[name])]}
            for name in topics
            if name in self._topics
        ]

    def close(self) -> None:
        self.closed = True


def test_default_topic_specs_and_kafka_settings() -> None:
    settings = Settings(
        kafka_bootstrap_servers=("localhost:9092",),
        kafka_topic_raw="iot.sensors.raw",
        kafka_topic_alerts="iot.alerts.anomalies",
        kafka_topic_dlq="iot.sensors.dlq",
    )
    specs = default_topic_specs(settings)
    assert [(s.name, s.num_partitions) for s in specs] == [
        ("iot.sensors.raw", 3),
        ("iot.alerts.anomalies", 3),
        ("iot.sensors.dlq", 1),
    ]


def test_ensure_kafka_topics_is_idempotent() -> None:
    fake_admin = _FakeKafkaAdminClient(initial_topics=["iot.sensors.raw"])
    settings = Settings()

    first = ensure_kafka_topics(settings=settings, admin_client=fake_admin)
    assert first["created"] == ["iot.alerts.anomalies", "iot.sensors.dlq"]
    assert first["partitions"] == {
        "iot.sensors.raw": 3,
        "iot.alerts.anomalies": 3,
        "iot.sensors.dlq": 1,
    }

    second = ensure_kafka_topics(settings=settings, admin_client=fake_admin)
    assert second["created"] == []
    assert len(fake_admin.created_batches) == 1
    assert not fake_admin.closed


@pytest.mark.skipif(
    os.getenv("RUN_INTEGRATION_TESTS", "0") != "1",
    reason="Defina RUN_INTEGRATION_TESTS=1 com Apache Kafka ativo para validar tópicos reais.",
)
def test_kafka_cluster_and_topics_integration() -> None:
    summary = ensure_kafka_topics()
    assert set(summary["topics"]) == {
        "iot.sensors.raw",
        "iot.alerts.anomalies",
        "iot.sensors.dlq",
    }
    assert summary["partitions"]["iot.sensors.raw"] == 3
    assert summary["partitions"]["iot.alerts.anomalies"] == 3
    assert summary["partitions"]["iot.sensors.dlq"] == 1
