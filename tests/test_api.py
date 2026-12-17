"""Testes unitários (TestClient) e integração real para a API REST FastAPI."""

from __future__ import annotations

import os
import uuid
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi.testclient import TestClient

from iot_platform.api.app import create_app
from iot_platform.config import Settings


class _FakeMongoRepo:
    def list_machines(self, line_id: str | None = None) -> list[dict[str, Any]]:
        data = [
            {
                "machine_id": "M1",
                "line_id": "L1",
                "name": "Torno CNC 01",
                "updated_at": datetime(2026, 12, 17, 12, 0, tzinfo=UTC),
            },
            {
                "machine_id": "M3",
                "line_id": "L2",
                "name": "Robo Solda 01",
                "updated_at": datetime(2026, 12, 17, 12, 0, tzinfo=UTC),
            },
        ]
        return [d for d in data if line_id is None or d["line_id"] == line_id]

    def list_sensors(self, machine_id: str | None = None) -> list[dict[str, Any]]:
        data = [{"sensor_id": "S1", "machine_id": "M1", "sensor_type": "temperatura"}]
        return [d for d in data if machine_id is None or d["machine_id"] == machine_id]

    def close(self) -> None:
        return None


class _FakeRedisRepo:
    def get_latest_sensor_state(self, sensor_id: str) -> dict[str, str]:
        if sensor_id == "S1":
            return {"machine_id": "M1", "value": "62.5", "status": "ok"}
        return {}

    def list_active_alerts(self) -> list[dict[str, str]]:
        return [
            {
                "machine_id": "M4",
                "sensor_id": "S6",
                "sensor_type": "vibracao",
                "value": "4.8",
                "status": "critical",
                "event_ts": "2026-12-17T12:00:00+00:00",
            }
        ]

    def close(self) -> None:
        return None


class _FakeCassandraRepo:
    def get_sensor_readings(self, sensor_id: str, bucket_date: Any, limit: int = 20) -> list[dict[str, Any]]:
        del bucket_date, limit
        return [
            {
                "sensor_id": sensor_id,
                "bucket_date": "2026-12-17",
                "event_ts": "2026-12-17T12:00:00+00:00",
                "machine_id": "M1",
                "value": 61.2,
                "status": "ok",
                "batch_id": "b1",
            }
        ]

    def close(self) -> None:
        return None


class _FakeNeo4jRepo:
    def find_impacted_machines_by_part(self, part_id: str) -> list[dict[str, Any]]:
        if part_id == "P1":
            return [{"maquina_origem": "M1", "maquinas_dependentes": ["M2", "M3", "M4"]}]
        return []

    def close(self) -> None:
        return None


def _build_offline_client() -> TestClient:
    def fake_publish(events: list[dict[str, Any]], settings: Settings) -> dict[str, Any]:
        del settings
        payload = events[0]
        if payload.get("value") == "invalido":
            return {"published_count": 0, "dlq_count": 1}
        return {"published_count": 1, "dlq_count": 0}

    app = create_app(
        settings=Settings(),
        mongo_factory=lambda _: _FakeMongoRepo(),
        redis_factory=lambda _: _FakeRedisRepo(),
        cassandra_factory=lambda _: _FakeCassandraRepo(),
        neo4j_factory=lambda _: _FakeNeo4jRepo(),
        publish_fn=fake_publish,
    )
    return TestClient(app)


def test_api_read_endpoints_and_not_found() -> None:
    client = _build_offline_client()

    health = client.get("/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

    machines = client.get("/machines?line_id=L1")
    assert machines.status_code == 200
    assert machines.json()["count"] == 1
    assert machines.json()["items"][0]["machine_id"] == "M1"

    sensors = client.get("/sensors?machine_id=M1")
    assert sensors.status_code == 200
    assert sensors.json()["items"][0]["sensor_id"] == "S1"

    latest_ok = client.get("/sensors/S1/latest")
    assert latest_ok.status_code == 200
    assert latest_ok.json()["value"] == "62.5"

    latest_missing = client.get("/sensors/S999/latest")
    assert latest_missing.status_code == 404

    alerts = client.get("/alerts/active")
    assert alerts.status_code == 200
    assert alerts.json()["count"] == 1

    history = client.get("/sensors/S1/history?bucket_date=2026-12-17&limit=5")
    assert history.status_code == 200
    assert history.json()["count"] == 1

    impact_ok = client.get("/impact/P1")
    assert impact_ok.status_code == 200
    assert impact_ok.json()["impact"][0]["maquina_origem"] == "M1"

    impact_missing = client.get("/impact/P999")
    assert impact_missing.status_code == 404


def test_api_post_readings_publishes_valid_and_rejects_dlq() -> None:
    client = _build_offline_client()

    valid_resp = client.post(
        "/readings",
        json={
            "reading_id": "api_r1",
            "sensor_id": "S1",
            "machine_id": "M1",
            "line_id": "L1",
            "sensor_type": "temperatura",
            "value": 64.0,
            "unit": "C",
            "status": "ok",
            "event_ts": "2026-12-17T12:00:00Z",
            "batch_id": "api_b1",
        },
    )
    assert valid_resp.status_code == 202
    assert valid_resp.json()["status"] == "published"

    invalid_resp = client.post("/readings", json={"machine_id": "M1", "value": "invalido"})
    assert invalid_resp.status_code == 422
    assert invalid_resp.json()["status"] == "routed_to_dlq"


@pytest.mark.skipif(
    os.getenv("RUN_INTEGRATION_TESTS", "0") != "1",
    reason="Defina RUN_INTEGRATION_TESTS=1 com Docker ativo para validar API contra bancos e Kafka.",
)
def test_api_end_to_end_against_live_services() -> None:
    client = TestClient(create_app())

    assert client.get("/health").status_code == 200
    machines_resp = client.get("/machines")
    assert machines_resp.status_code == 200
    assert machines_resp.json()["count"] >= 4

    latest_resp = client.get("/sensors/S1/latest")
    assert latest_resp.status_code == 200
    assert latest_resp.json()["sensor_id"] == "S1"

    impact_resp = client.get("/impact/P1")
    assert impact_resp.status_code == 200
    assert impact_resp.json()["count"] >= 1

    reading_id = f"api_itest_{uuid.uuid4().hex[:8]}"
    post_resp = client.post(
        "/readings",
        json={
            "reading_id": reading_id,
            "sensor_id": "S1",
            "machine_id": "M1",
            "line_id": "L1",
            "sensor_type": "temperatura",
            "value": 63.5,
            "unit": "C",
            "status": "ok",
            "event_ts": datetime.now(UTC).isoformat(),
            "batch_id": "api_itest",
        },
    )
    assert post_resp.status_code == 202
    assert post_resp.json()["summary"]["published_count"] == 1
