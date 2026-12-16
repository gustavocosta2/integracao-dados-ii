"""Consumidor streaming Kafka com detecção de anomalias e persistência poliglota."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import sys
from collections import defaultdict
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

from kafka import KafkaConsumer
from pydantic import ValidationError

from iot_platform.config import Settings
from iot_platform.models import SensorReading
from iot_platform.run_ingestion import persist_readings_polyglot
from iot_platform.streaming.kafka_admin import ensure_kafka_topics
from iot_platform.streaming.producer import _default_producer_factory, _send_with_retry

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("iot_platform.kafka_consumer")


class AnomalyTracker:
    """Rastreia anomalias consecutivas por sensor para escalar incidentes persistentes."""

    def __init__(self, consecutive_threshold: int = 2) -> None:
        if consecutive_threshold <= 0:
            raise ValueError("consecutive_threshold deve ser maior que zero.")
        self.consecutive_threshold = consecutive_threshold
        self._streaks: dict[tuple[str, str], int] = defaultdict(int)

    def evaluate(self, reading: SensorReading) -> dict[str, Any] | None:
        """Atualiza estado do sensor e retorna evento de alerta quando houver anomalia."""
        key = (reading.machine_id, reading.sensor_id)
        if reading.status == "ok":
            self._streaks[key] = 0
            return None

        self._streaks[key] += 1
        streak = self._streaks[key]
        escalated = streak >= self.consecutive_threshold
        return {
            "alert_id": f"alert_{reading.reading_id}",
            "reading_id": reading.reading_id,
            "machine_id": reading.machine_id,
            "line_id": reading.line_id,
            "sensor_id": reading.sensor_id,
            "sensor_type": reading.sensor_type,
            "value": reading.value,
            "unit": reading.unit,
            "status": reading.status,
            "severity": "critical" if (escalated or reading.status == "critical") else "warning",
            "alert_type": "persistent_anomaly" if escalated else "point_anomaly",
            "consecutive_anomalies": streak,
            "escalated": escalated,
            "event_ts": reading.event_ts.isoformat(),
            "detected_at": datetime.now(UTC).isoformat(),
        }


def _build_stream_batch_id(readings: list[SensorReading]) -> str:
    """Gera batch_id determinístico para micro-lote consumido do Kafka."""
    joined = "|".join(sorted(item.reading_id for item in readings))
    digest = hashlib.sha256(joined.encode("utf-8")).hexdigest()[:10]
    return f"kafka_{digest}"


def process_streaming_records(
    raw_records: Iterable[dict[str, Any]],
    settings: Settings | None = None,
    producer: Any | None = None,
    persist_storage: bool = True,
    consecutive_threshold: int = 2,
    persist_fn: Any = persist_readings_polyglot,
) -> dict[str, Any]:
    """Valida eventos recebidos, gera alertas de anomalias e persiste em Bronze + NoSQL."""
    resolved = settings or Settings()
    owns_producer = producer is None
    kafka_producer = producer or _default_producer_factory(resolved)
    tracker = AnomalyTracker(consecutive_threshold=consecutive_threshold)

    consumed_count = 0
    valid_readings: list[SensorReading] = []
    alerts_emitted: list[dict[str, Any]] = []
    escalated_count = 0
    dlq_count = 0

    try:
        for payload in raw_records:
            consumed_count += 1
            try:
                reading = SensorReading.model_validate(payload)
            except ValidationError as exc:
                dlq_key = (
                    str(payload.get("machine_id") or "invalid")
                    if isinstance(payload, dict)
                    else "invalid"
                )
                dlq_payload = {
                    "source_topic": resolved.kafka_topic_raw,
                    "error": str(exc),
                    "failed_at": datetime.now(UTC).isoformat(),
                    "original_payload": payload,
                }
                _send_with_retry(
                    kafka_producer,
                    resolved.kafka_topic_dlq,
                    key=dlq_key,
                    value=dlq_payload,
                )
                dlq_count += 1
                logger.warning("Consumidor enviou payload inválido para DLQ: key=%s", dlq_key)
                continue

            valid_readings.append(reading)
            alert_event = tracker.evaluate(reading)
            if alert_event is not None:
                _send_with_retry(
                    kafka_producer,
                    resolved.kafka_topic_alerts,
                    key=reading.machine_id,
                    value=alert_event,
                )
                alerts_emitted.append(alert_event)
                if alert_event["escalated"]:
                    escalated_count += 1

        kafka_producer.flush()
    finally:
        if owns_producer:
            kafka_producer.close()

    persisted_summary: dict[str, Any] | None = None
    persisted_batch_id: str | None = None
    if persist_storage and valid_readings:
        persisted_batch_id = _build_stream_batch_id(valid_readings)
        persisted_summary = persist_fn(
            readings=valid_readings,
            batch_id=persisted_batch_id,
            settings=resolved,
        )

    summary = {
        "consumed_count": consumed_count,
        "valid_count": len(valid_readings),
        "alerts_count": len(alerts_emitted),
        "escalated_alerts_count": escalated_count,
        "dlq_count": dlq_count,
        "persisted_batch_id": persisted_batch_id,
        "persisted_summary": persisted_summary,
    }
    logger.info("Processamento streaming concluído: %s", summary)
    return summary


def consume_streaming_batch(
    max_messages: int = 100,
    timeout_ms: int = 3000,
    group_id: str | None = None,
    auto_offset_reset: str = "earliest",
    persist_storage: bool = True,
    consecutive_threshold: int = 2,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """Consome mensagens pendentes de `iot.sensors.raw`, gera alertas e persiste nos bancos."""
    resolved = settings or Settings()
    ensure_kafka_topics(resolved)

    def _safe_json_loads(raw_bytes: bytes) -> Any:
        try:
            return json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return {"_decode_error": str(exc), "_raw": repr(raw_bytes)}

    consumer = KafkaConsumer(
        resolved.kafka_topic_raw,
        bootstrap_servers=list(resolved.kafka_bootstrap_servers),
        group_id=group_id or resolved.kafka_consumer_group,
        auto_offset_reset=auto_offset_reset,
        enable_auto_commit=True,
        consumer_timeout_ms=timeout_ms,
        value_deserializer=_safe_json_loads,
    )

    records: list[Any] = []
    try:
        for message in consumer:
            records.append(message.value)
            if len(records) >= max_messages:
                break
    finally:
        consumer.close()

    return process_streaming_records(
        records,
        settings=resolved,
        persist_storage=persist_storage,
        consecutive_threshold=consecutive_threshold,
    )


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Consumidor streaming Kafka com detecção de anomalias e persistência."
    )
    parser.add_argument("--max-messages", type=int, default=100, help="Limite de mensagens por lote.")
    parser.add_argument("--timeout-ms", type=int, default=3000, help="Timeout sem novas mensagens (ms).")
    parser.add_argument(
        "--consecutive-threshold",
        type=int,
        default=2,
        help="Quantidade de anomalias seguidas para escalar alerta persistente.",
    )
    parser.add_argument(
        "--no-persist",
        action="store_true",
        help="Não grava em MinIO/NoSQL (apenas emite alertas no tópico Kafka).",
    )
    return parser.parse_args()


def main() -> int:
    args = _parse_args()
    consume_streaming_batch(
        max_messages=args.max_messages,
        timeout_ms=args.timeout_ms,
        persist_storage=not args.no_persist,
        consecutive_threshold=args.consecutive_threshold,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
