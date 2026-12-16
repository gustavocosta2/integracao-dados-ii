"""Produtor streaming Apache Kafka com validação de contrato, retry e DLQ."""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from typing import Any

from kafka import KafkaProducer
from kafka.errors import KafkaError
from pydantic import ValidationError

from iot_platform.config import Settings
from iot_platform.models import SensorReading
from iot_platform.simulator import default_factory_topology, generate_readings_batch
from iot_platform.streaming.kafka_admin import ensure_kafka_topics

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("iot_platform.kafka_producer")


class CircuitBreakerOpenError(RuntimeError):
    """Sinaliza que o disjuntor abriu após falhas consecutivas no broker."""


class SimpleCircuitBreaker:
    """Disjuntor simples para proteger o produtor contra indisponibilidade contínua."""

    def __init__(self, failure_threshold: int = 3) -> None:
        if failure_threshold <= 0:
            raise ValueError("failure_threshold deve ser maior que zero.")
        self.failure_threshold = failure_threshold
        self.consecutive_failures = 0
        self.is_open = False

    def record_success(self) -> None:
        self.consecutive_failures = 0
        self.is_open = False

    def record_failure(self) -> None:
        self.consecutive_failures += 1
        if self.consecutive_failures >= self.failure_threshold:
            self.is_open = True


def _default_producer_factory(settings: Settings) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=list(settings.kafka_bootstrap_servers),
        acks="all",
        retries=0,
        key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        request_timeout_ms=10000,
    )


def _send_with_retry(
    producer: Any,
    topic: str,
    key: str,
    value: dict[str, Any],
    max_retries: int = 3,
    base_backoff_seconds: float = 0.2,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> tuple[Any, int]:
    """Envia mensagem com retry e backoff exponencial em falhas transitórias."""
    retries_used = 0
    for attempt in range(max_retries + 1):
        try:
            future = producer.send(topic, key=key, value=value)
            metadata = future.get(timeout=10)
            return metadata, retries_used
        except (KafkaError, TimeoutError, OSError) as exc:
            if attempt >= max_retries:
                raise
            retries_used += 1
            wait_time = base_backoff_seconds * (2**attempt)
            logger.warning(
                "Falha transitória ao publicar no tópico '%s' (tentativa %d/%d): %s. "
                "Aguardando %.2fs.",
                topic,
                attempt + 1,
                max_retries,
                exc,
                wait_time,
            )
            sleep_fn(wait_time)
    raise RuntimeError("Estado inesperado no laço de retry.")


def publish_sensor_events(
    events: Iterable[SensorReading | dict[str, Any]],
    settings: Settings | None = None,
    producer: Any | None = None,
    ensure_topics: bool = True,
    max_retries: int = 3,
    base_backoff_seconds: float = 0.2,
    interval_seconds: float = 0.0,
    failure_threshold: int = 5,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Valida contrato Pydantic e publica eventos no Kafka com DLQ para inválidos."""
    resolved = settings or Settings()
    if ensure_topics and producer is None:
        ensure_kafka_topics(resolved)

    owns_producer = producer is None
    kafka_producer = producer or _default_producer_factory(resolved)
    breaker = SimpleCircuitBreaker(failure_threshold=failure_threshold)

    published_count = 0
    dlq_count = 0
    retries_total = 0
    partitions_used: set[int] = set()

    try:
        for raw_event in events:
            if breaker.is_open:
                raise CircuitBreakerOpenError(
                    "Circuit breaker aberto após falhas consecutivas ao publicar no Kafka."
                )

            raw_dict = (
                raw_event.model_dump(mode="json")
                if isinstance(raw_event, SensorReading)
                else dict(raw_event)
            )
            try:
                reading = (
                    raw_event
                    if isinstance(raw_event, SensorReading)
                    else SensorReading.model_validate(raw_dict)
                )
            except ValidationError as exc:
                dlq_payload = {
                    "source_topic": resolved.kafka_topic_raw,
                    "error": str(exc),
                    "failed_at": datetime.now(UTC).isoformat(),
                    "original_payload": raw_dict,
                }
                dlq_key = str(raw_dict.get("machine_id") or "invalid")
                _, dlq_retries = _send_with_retry(
                    kafka_producer,
                    resolved.kafka_topic_dlq,
                    key=dlq_key,
                    value=dlq_payload,
                    max_retries=max_retries,
                    base_backoff_seconds=base_backoff_seconds,
                    sleep_fn=sleep_fn,
                )
                retries_total += dlq_retries
                dlq_count += 1
                breaker.record_success()
                logger.warning("Payload inválido encaminhado para DLQ: key=%s", dlq_key)
                continue

            try:
                metadata, retries_used = _send_with_retry(
                    kafka_producer,
                    resolved.kafka_topic_raw,
                    key=reading.machine_id,
                    value=reading.model_dump(mode="json"),
                    max_retries=max_retries,
                    base_backoff_seconds=base_backoff_seconds,
                    sleep_fn=sleep_fn,
                )
            except (KafkaError, TimeoutError, OSError) as exc:
                breaker.record_failure()
                logger.error("Erro persistente ao publicar leitura '%s': %s", reading.reading_id, exc)
                if breaker.is_open:
                    raise CircuitBreakerOpenError(
                        "Circuit breaker aberto após falhas consecutivas ao publicar no Kafka."
                    ) from exc
                raise

            breaker.record_success()
            retries_total += retries_used
            published_count += 1
            if metadata is not None and getattr(metadata, "partition", None) is not None:
                partitions_used.add(int(metadata.partition))

            if interval_seconds > 0:
                sleep_fn(interval_seconds)

        kafka_producer.flush()
    finally:
        if owns_producer:
            kafka_producer.close()

    summary = {
        "topic_raw": resolved.kafka_topic_raw,
        "topic_dlq": resolved.kafka_topic_dlq,
        "published_count": published_count,
        "dlq_count": dlq_count,
        "retries_total": retries_total,
        "partitions_used": sorted(partitions_used),
    }
    logger.info("Publicação Kafka concluída: %s", summary)
    return summary


def run_streaming_producer(
    count_per_sensor: int = 5,
    seed: int = 42,
    anomaly_rate: float = 0.2,
    rounds: int = 1,
    interval_seconds: float = 0.0,
    batch_prefix: str = "stream",
    inject_invalid: bool = False,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """Gera rodadas de leituras simuladas e envia para o tópico Kafka em tempo real."""
    resolved = settings or Settings()
    ensure_kafka_topics(resolved)
    topology = default_factory_topology()

    total_published = 0
    total_dlq = 0
    total_retries = 0
    partitions_used: set[int] = set()

    for round_idx in range(rounds):
        batch_id = f"{batch_prefix}_{datetime.now(UTC).strftime('%Y%m%dT%H%M%S')}_{round_idx}"
        events: list[SensorReading | dict[str, Any]] = list(
            generate_readings_batch(
                sensors=topology.sensors,
                count_per_sensor=count_per_sensor,
                seed=seed + round_idx,
                anomaly_rate=anomaly_rate,
                batch_id=batch_id,
            )
        )
        if inject_invalid and round_idx == 0:
            events.append(
                {
                    "reading_id": f"{batch_id}_invalid_payload",
                    "sensor_id": "S1",
                    "machine_id": "M1",
                    "line_id": "L1",
                    "sensor_type": "temperatura",
                    "value": "dado_corrompido_fora_contrato",
                    "unit": "C",
                    "status": "ok",
                    "event_ts": datetime.now(UTC).isoformat(),
                    "batch_id": batch_id,
                }
            )
        res = publish_sensor_events(
            events,
            settings=resolved,
            ensure_topics=False,
            interval_seconds=interval_seconds,
        )
        total_published += res["published_count"]
        total_dlq += res["dlq_count"]
        total_retries += res["retries_total"]
        partitions_used.update(res["partitions_used"])

    return {
        "rounds": rounds,
        "published_count": total_published,
        "dlq_count": total_dlq,
        "retries_total": total_retries,
        "partitions_used": sorted(partitions_used),
    }


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Produtor streaming Apache Kafka para leituras de sensores IoT."
    )
    parser.add_argument("--count", type=int, default=5, help="Leituras por sensor por rodada.")
    parser.add_argument("--seed", type=int, default=42, help="Semente inicial do simulador.")
    parser.add_argument("--anomaly-rate", type=float, default=0.25, help="Taxa de anomalias.")
    parser.add_argument("--rounds", type=int, default=1, help="Quantidade de rodadas de envio.")
    parser.add_argument(
        "--interval",
        type=float,
        default=0.0,
        help="Intervalo em segundos entre eventos (use 0.2 para simular tempo real).",
    )
    parser.add_argument(
        "--inject-fault",
        action="store_true",
        help="Injeta 1 payload inválido proposital para demonstrar roteamento na DLQ.",
    )
    return parser.parse_args()


def main() -> int:
    args = _parse_args()
    run_streaming_producer(
        count_per_sensor=args.count,
        seed=args.seed,
        anomaly_rate=args.anomaly_rate,
        rounds=args.rounds,
        interval_seconds=args.interval,
        inject_invalid=args.inject_fault,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
