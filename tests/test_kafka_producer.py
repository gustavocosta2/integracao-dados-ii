"""Testes unitários, de resiliência e integração para o produtor Kafka."""

from __future__ import annotations

import json
import math
import os
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pytest
from kafka import KafkaConsumer
from kafka.errors import KafkaTimeoutError

from iot_platform.config import Settings
from iot_platform.simulator import default_factory_topology, generate_readings_batch
from iot_platform.streaming.producer import (
    CircuitBreakerOpenError,
    publish_sensor_events,
    run_streaming_producer,
)


@dataclass
class _FakeMetadata:
    topic: str
    partition: int
    offset: int


class _FakeFuture:
    def __init__(self, metadata: _FakeMetadata | None = None, exc: Exception | None = None) -> None:
        self._metadata = metadata
        self._exc = exc

    def get(self, timeout: int = 10) -> _FakeMetadata:
        del timeout
        if self._exc is not None:
            raise self._exc
        assert self._metadata is not None
        return self._metadata


class _FakeKafkaProducer:
    def __init__(self, failures_before_success: int = 0) -> None:
        self.sent: list[tuple[str, str, dict[str, Any]]] = []
        self.failures_remaining = failures_before_success
        self.flushed = False
        self.closed = False

    def send(self, topic: str, key: str, value: dict[str, Any]) -> _FakeFuture:
        if self.failures_remaining > 0:
            self.failures_remaining -= 1
            return _FakeFuture(exc=KafkaTimeoutError("broker ocupado"))

        partition = sum(ord(ch) for ch in key) % 3
        offset = len(self.sent)
        self.sent.append((topic, key, value))
        return _FakeFuture(metadata=_FakeMetadata(topic=topic, partition=partition, offset=offset))

    def flush(self) -> None:
        self.flushed = True

    def close(self) -> None:
        self.closed = True


def test_producer_validates_contract_partitions_by_machine_and_routes_invalid_to_dlq() -> None:
    topology = default_factory_topology()
    valid_readings = generate_readings_batch(
        sensors=topology.sensors[:2],
        count_per_sensor=1,
        base_time=datetime(2026, 12, 16, 11, 0, tzinfo=UTC),
        seed=7,
        batch_id="stream_unit_01",
    )
    invalid_payload = {
        "reading_id": "bad_01",
        "sensor_id": "S1",
        "machine_id": "M1",
        "line_id": "L1",
        "sensor_type": "temperatura",
        "value": math.nan,
        "unit": "C",
        "status": "ok",
        "event_ts": "2026-12-16T11:00:00Z",
        "batch_id": "stream_unit_01",
    }

    fake_producer = _FakeKafkaProducer()
    summary = publish_sensor_events(
        [valid_readings[0], invalid_payload, valid_readings[1]],
        settings=Settings(),
        producer=fake_producer,
        ensure_topics=False,
    )

    assert summary["published_count"] == 2
    assert summary["dlq_count"] == 1
    assert fake_producer.flushed
    assert fake_producer.sent[0][0] == "iot.sensors.raw"
    assert fake_producer.sent[0][1] == valid_readings[0].machine_id
    assert fake_producer.sent[1][0] == "iot.sensors.dlq"
    assert "original_payload" in fake_producer.sent[1][2]


def test_producer_retries_with_exponential_backoff_on_transient_errors() -> None:
    topology = default_factory_topology()
    readings = generate_readings_batch(
        sensors=topology.sensors[:1],
        count_per_sensor=1,
        base_time=datetime(2026, 12, 16, 11, 5, tzinfo=UTC),
        seed=10,
        batch_id="stream_retry_01",
    )
    fake_producer = _FakeKafkaProducer(failures_before_success=2)
    waits: list[float] = []

    summary = publish_sensor_events(
        readings,
        settings=Settings(),
        producer=fake_producer,
        ensure_topics=False,
        max_retries=3,
        base_backoff_seconds=0.1,
        sleep_fn=waits.append,
    )

    assert summary["published_count"] == 1
    assert summary["retries_total"] == 2
    assert waits == [0.1, 0.2]


def test_producer_circuit_breaker_opens_after_consecutive_failures() -> None:
    topology = default_factory_topology()
    readings = generate_readings_batch(
        sensors=topology.sensors[:1],
        count_per_sensor=1,
        base_time=datetime(2026, 12, 16, 11, 10, tzinfo=UTC),
        seed=11,
        batch_id="stream_cb_01",
    )
    fake_producer = _FakeKafkaProducer(failures_before_success=10)

    with pytest.raises(CircuitBreakerOpenError):
        publish_sensor_events(
            readings,
            settings=Settings(),
            producer=fake_producer,
            ensure_topics=False,
            max_retries=1,
            base_backoff_seconds=0.0,
            failure_threshold=1,
            sleep_fn=lambda _: None,
        )


@pytest.mark.skipif(
    os.getenv("RUN_INTEGRATION_TESTS", "0") != "1",
    reason="Defina RUN_INTEGRATION_TESTS=1 com Apache Kafka ativo para testar publicação real.",
)
def test_streaming_producer_publishes_real_events_and_dlq_to_kafka() -> None:
    settings = Settings()
    unique_prefix = f"itest_{uuid.uuid4().hex[:8]}"

    summary = run_streaming_producer(
        count_per_sensor=1,
        seed=99,
        anomaly_rate=0.5,
        rounds=1,
        batch_prefix=unique_prefix,
        inject_invalid=True,
        settings=settings,
    )
    assert summary["published_count"] == 6
    assert summary["dlq_count"] == 1
    assert len(summary["partitions_used"]) >= 2

    consumer = KafkaConsumer(
        settings.kafka_topic_raw,
        bootstrap_servers=list(settings.kafka_bootstrap_servers),
        auto_offset_reset="earliest",
        consumer_timeout_ms=4000,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
    try:
        matched = [
            msg.value
            for msg in consumer
            if isinstance(msg.value, dict)
            and str(msg.value.get("batch_id", "")).startswith(unique_prefix)
        ]
    finally:
        consumer.close()

    assert len(matched) == 6
