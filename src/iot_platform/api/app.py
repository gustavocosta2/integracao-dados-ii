"""Aplicação FastAPI da Plataforma IoT (consulta NoSQL/Grafo e ingestão Kafka)."""

from __future__ import annotations

import logging
import sys
from collections.abc import Callable
from datetime import UTC, date, datetime
from typing import Annotated, Any

import uvicorn
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse

from iot_platform.config import Settings
from iot_platform.storage.cassandra_repo import CassandraTimeSeriesRepository
from iot_platform.storage.mongo_repo import MongoCatalogRepository
from iot_platform.storage.neo4j_repo import Neo4jTopologyRepository
from iot_platform.storage.redis_repo import RedisStateRepository
from iot_platform.streaming.producer import publish_sensor_events

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("iot_platform.api")


def _serialize_mongo_doc(doc: dict[str, Any]) -> dict[str, Any]:
    """Converte timestamps aninhados para ISO-8601 preservando resposta JSON limpa."""
    serialized: dict[str, Any] = {}
    for key, value in doc.items():
        if isinstance(value, datetime):
            serialized[key] = value.isoformat()
        elif isinstance(value, dict):
            serialized[key] = _serialize_mongo_doc(value)
        elif isinstance(value, list):
            serialized[key] = [
                _serialize_mongo_doc(item)
                if isinstance(item, dict)
                else (item.isoformat() if isinstance(item, datetime) else item)
                for item in value
            ]
        else:
            serialized[key] = value
    return serialized


def create_app(
    settings: Settings | None = None,
    mongo_factory: Callable[[Settings], Any] | None = None,
    redis_factory: Callable[[Settings], Any] | None = None,
    cassandra_factory: Callable[[Settings], Any] | None = None,
    neo4j_factory: Callable[[Settings], Any] | None = None,
    publish_fn: Callable[..., dict[str, Any]] | None = None,
) -> FastAPI:
    """Cria instância FastAPI configurada com integrações NoSQL e Kafka."""
    resolved = settings or Settings()

    make_mongo = mongo_factory or (
        lambda cfg: MongoCatalogRepository(uri=cfg.mongo_uri, db_name=cfg.mongo_db)
    )
    make_redis = redis_factory or (
        lambda cfg: RedisStateRepository(host=cfg.redis_host, port=cfg.redis_port, db=cfg.redis_db)
    )
    make_cassandra = cassandra_factory or (
        lambda cfg: CassandraTimeSeriesRepository(
            hosts=cfg.cassandra_hosts,
            port=cfg.cassandra_port,
            keyspace=cfg.cassandra_keyspace,
        )
    )
    make_neo4j = neo4j_factory or (
        lambda cfg: Neo4jTopologyRepository(
            uri=cfg.neo4j_uri,
            user=cfg.neo4j_user,
            password=cfg.neo4j_password,
        )
    )
    send_events = publish_fn or publish_sensor_events

    api = FastAPI(
        title="Plataforma IoT Industrial API",
        description="API REST integrando catálogo MongoDB, estado Redis, séries Cassandra, grafo Neo4j e streaming Kafka.",
        version="1.0.0",
    )

    @api.get("/health", tags=["Sistema"])
    def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "kafka_topic_raw": resolved.kafka_topic_raw,
            "mongo_db": resolved.mongo_db,
            "cassandra_keyspace": resolved.cassandra_keyspace,
        }

    @api.get("/machines", tags=["Catálogo (MongoDB)"])
    def list_machines(line_id: Annotated[str | None, Query()] = None) -> dict[str, Any]:
        repo = make_mongo(resolved)
        try:
            items = [_serialize_mongo_doc(doc) for doc in repo.list_machines(line_id=line_id)]
            return {"count": len(items), "items": items}
        finally:
            repo.close()

    @api.get("/sensors", tags=["Catálogo (MongoDB)"])
    def list_sensors(machine_id: Annotated[str | None, Query()] = None) -> dict[str, Any]:
        repo = make_mongo(resolved)
        try:
            items = [_serialize_mongo_doc(doc) for doc in repo.list_sensors(machine_id=machine_id)]
            return {"count": len(items), "items": items}
        finally:
            repo.close()

    @api.get("/sensors/{sensor_id}/latest", tags=["Tempo Real (Redis)"])
    def get_latest_sensor_reading(sensor_id: str) -> dict[str, Any]:
        repo = make_redis(resolved)
        try:
            state = repo.get_latest_sensor_state(sensor_id)
        finally:
            repo.close()
        if not state:
            raise HTTPException(
                status_code=404,
                detail=f"Nenhuma leitura recente encontrada no Redis para '{sensor_id}'.",
            )
        return {"sensor_id": sensor_id, **state}

    @api.get("/alerts/active", tags=["Tempo Real (Redis)"])
    def list_active_alerts() -> dict[str, Any]:
        repo = make_redis(resolved)
        try:
            items = repo.list_active_alerts()
            return {"count": len(items), "items": items}
        finally:
            repo.close()

    @api.get("/sensors/{sensor_id}/history", tags=["Séries Temporais (Cassandra)"])
    def get_sensor_history(
        sensor_id: str,
        bucket_date: Annotated[date | None, Query()] = None,
        limit: Annotated[int, Query(ge=1, le=200)] = 20,
    ) -> dict[str, Any]:
        target_day = bucket_date or datetime.now(UTC).date()
        repo = make_cassandra(resolved)
        try:
            items = repo.get_sensor_readings(sensor_id=sensor_id, bucket_date=target_day, limit=limit)
            return {
                "sensor_id": sensor_id,
                "bucket_date": str(target_day),
                "count": len(items),
                "items": items,
            }
        finally:
            repo.close()

    @api.get("/impact/{part_id}", tags=["Grafo de Impacto (Neo4j)"])
    def get_part_impact(part_id: str) -> dict[str, Any]:
        repo = make_neo4j(resolved)
        try:
            impact = repo.find_impacted_machines_by_part(part_id)
        finally:
            repo.close()
        if not impact:
            raise HTTPException(
                status_code=404,
                detail=f"Peça '{part_id}' não encontrada no grafo Neo4j.",
            )
        return {"part_id": part_id, "count": len(impact), "impact": impact}

    @api.post("/readings", status_code=202, tags=["Ingestão Streaming (Kafka)"])
    def ingest_reading(payload: dict[str, Any]) -> JSONResponse:
        summary = send_events([payload], settings=resolved)
        if summary.get("dlq_count", 0) > 0:
            return JSONResponse(
                status_code=422,
                content={
                    "status": "routed_to_dlq",
                    "detail": "Payload inválido encaminhado para a Dead Letter Queue.",
                    "summary": summary,
                },
            )
        return JSONResponse(
            status_code=202,
            content={
                "status": "published",
                "reading_id": payload.get("reading_id"),
                "summary": summary,
            },
        )

    return api


app = create_app()


def main() -> int:
    uvicorn.run("iot_platform.api.app:app", host="0.0.0.0", port=8000, reload=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
