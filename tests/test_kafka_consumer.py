"""Testes unitários e de integração para o consumidor streaming e detector de anomalias."""

from __future__ import annotations

import json
import os
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from kafka import KafkaConsumer

from iot_platform.config import Settings
from iot_platform.models import SensorReading
from iot_platform.streaming.consumer import (
    AnomalyTracker,
    consume_streaming_batch,
    process_streaming_records,
)
from iot_platform.streaming.producer import run_streaming_producer


@dataclass
class _FakeMetadata:
    topic: str
    partition: int
    offset: int


class _FakeFuture:
    def __init__(self, metadata: _FakeMetadata) -> None:
        self._metadata = metadata

    def get(self, timeout: int = 10) -> _FakeMetadata:
        del timeout
        return self._metadata


class _FakeProducer:
    def __init__(self) -> None:
        self.sent: list[tuple[str, str, dict[str, Any]]] = []
        self.flushed = False

    def send(self, topic: str, key: str, value: dict[str, Any]) -> _FakeFuture:
        offset = len(self.sent)
        self.sent.append((topic, key, value))
        return _FakeFuture(_FakeMetadata(topic=topic, partition=0, offset=offset))

    def flush(self) -> None:
        self.flushed = True

    def close(self) -> None:
        return None


def _make_reading(reading_id: str, status: str, seconds_offset: int) -> dict[str, Any]:
    value = {"ok": 55.0, "warning": 80.0, "critical": 95.0}[status]
    return {
        "reading_id": reading_id,
        "sensor_id": "S1",
        "machine_id": "M1",
        "line_id": "L1",
        "sensor_type": "temperatura",
        "value": value,
        "unit": "C",
        "status": status,
        "event_ts": (datetime(2026, 12, 16, 12, 0, tzinfo=UTC) + timedelta(seconds=seconds_offset)).isoformat(),
        "batch_id": "stream_test_batch",
    }


def test_anomaly_tracker_escalates_consecutive_and_resets_on_ok() -> None:
    tracker = AnomalyTracker(consecutive_threshold=2)

    alert1 = tracker.evaluate(SensorReading.model_validate(_make_reading("r1", "warning", 0)))
    assert alert1 is not None
    assert alert1["escalated"] is False
    assert alert1["alert_type"] == "point_anomaly"
    assert alert1["severity"] == "warning"

    alert2 = tracker.evaluate(SensorReading.model_validate(_make_reading("r2", "warning", 10)))
    assert alert2 is not None
    assert alert2["escalated"] is True
    assert alert2["alert_type"] == "persistent_anomaly"
    assert alert2["severity"] == "critical"
    assert alert2["consecutive_anomalies"] == 2

    ok_event = tracker.evaluate(SensorReading.model_validate(_make_reading("r3", "ok", 20)))
    assert ok_event is None

    alert3 = tracker.evaluate(SensorReading.model_validate(_make_reading("r4", "warning", 30)))
    assert alert3 is not None
    assert alert3["escalated"] is False
    assert alert3["consecutive_anomalies"] == 1


def test_consumer_routes_corrupted_payload_to_dlq_and_persists_valid_readings() -> None:
    fake_producer = _FakeProducer()
    persisted_calls: list[dict[str, Any]] = []

    def _fake_persist(readings: list[SensorReading], batch_id: str, settings: Settings) -> dict[str, Any]:
        del settings
        persisted_calls.append({"count": len(readings), "batch_id": batch_id})
        return {"batch_id": batch_id, "readings_count": len(readings)}

    records = [
        _make_reading("r1", "warning", 0),
        {"_decode_error": "json invalido", "machine_id": "M2"},
        _make_reading("r2", "critical", 10),
    ]

    summary = process_streaming_records(
        records,
        settings=Settings(),
        producer=fake_producer,
        persist_storage=True,
        consecutive_threshold=2,
        persist_fn=_fake_persist,
    )

    assert summary["consumed_count"] == 3
    assert summary["valid_count"] == 2
    assert summary["alerts_count"] == 2
    assert summary["escalated_alerts_count"] == 1
    assert summary["dlq_count"] == 1
    assert len(persisted_calls) == 1
    assert fake_producer.flushed

    topics_sent = [item[0] for item in fake_producer.sent]
    assert topics_sent == [
        "iot.alerts.anomalies",
        "iot.sensors.dlq",
        "iot.alerts.anomalies",
    ]


@pytest.mark.skipif(
    os.getenv("RUN_INTEGRATION_TESTS", "0") != "1",
    reason="Defina RUN_INTEGRATION_TESTS=1 com stack Docker e Kafka ativos para validar streaming.",
)
def test_streaming_producer_to_consumer_and_alerts_integration() -> None:
    settings = Settings()
    unique_prefix = f"stream_e2e_{uuid.uuid4().hex[:8]}"
    unique_group = f"itest_group_{uuid.uuid4().hex[:8]}"

    prod_summary = run_streaming_producer(
        count_per_sensor=2,
        seed=77,
        anomaly_rate=1.0,
        rounds=1,
        batch_prefix=unique_prefix,
        settings=settings,
    )
    assert prod_summary["published_count"] == 12

    cons_summary = consume_streaming_batch(
        max_messages=500,
        timeout_ms=3000,
        group_id=unique_group,
        auto_offset_reset="earliest",
        persist_storage=True,
        consecutive_threshold=2,
        settings=settings,
    )
    assert cons_summary["valid_count"] >= 12
    assert cons_summary["alerts_count"] >= 12
    assert cons_summary["persisted_summary"] is not None
    assert cons_summary["persisted_summary"]["neo4j_alerts"] >= 12

    alert_consumer = KafkaConsumer(
        settings.kafka_topic_alerts,
        bootstrap_servers=list(settings.kafka_bootstrap_servers),
        auto_offset_reset="earliest",
        consumer_timeout_ms=3000,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
    try:
        alerts = [
            msg.value
            for msg in alert_consumer
            if isinstance(msg.value, dict) and str(msg.value.get("reading_id", "")).startswith(unique_prefix)
        ]
    finally:
        alert_consumer.close()

    assert len(alerts) == 12
    assert any(alert.get("escalated") is True for alert in alerts)
