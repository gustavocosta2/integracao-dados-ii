"""Testes para o orquestrador único de demonstração ao vivo (Entrega 3)."""

from __future__ import annotations

from iot_platform.config import Settings
from iot_platform.demo_live import run_live_demo


def test_run_live_demo_orchestrates_all_six_stages_in_order() -> None:
    calls: list[str] = []

    def fake_topics(settings: Settings) -> dict:
        del settings
        calls.append("topics")
        return {"topics": ["iot.sensors.raw", "iot.alerts.anomalies", "iot.sensors.dlq"]}

    def fake_produce(**kwargs) -> dict:
        assert kwargs.get("inject_invalid") is True
        calls.append("produce")
        return {"published_count": 24, "dlq_count": 1}

    def fake_consume(**kwargs) -> dict:
        del kwargs
        calls.append("consume")
        return {"valid_count": 24, "alerts_count": 6, "escalated_alerts_count": 2}

    def fake_silver(settings: Settings) -> dict:
        del settings
        calls.append("silver")
        return {"silver_total_rows": 24}

    def fake_gold(settings: Settings) -> dict:
        del settings
        calls.append("gold")
        return {"machine_hourly_rows": 18, "line_daily_rows": 4}

    def fake_quality(settings: Settings, raise_on_failure: bool = True) -> dict:
        assert raise_on_failure is True
        del settings
        calls.append("quality")
        return {"passed": True, "total_checks": 8, "failed_count": 0}

    summary = run_live_demo(
        count_per_sensor=4,
        interval_seconds=0.0,
        settings=Settings(),
        ensure_topics_fn=fake_topics,
        produce_fn=fake_produce,
        consume_fn=fake_consume,
        silver_fn=fake_silver,
        gold_fn=fake_gold,
        quality_fn=fake_quality,
    )

    assert calls == ["topics", "produce", "consume", "silver", "gold", "quality"]
    assert summary["stream_published"] == 24
    assert summary["stream_dlq"] == 1
    assert summary["stream_alerts"] == 6
    assert summary["stream_escalated_alerts"] == 2
    assert summary["silver_rows"] == 24
    assert summary["gold_machine_rows"] == 18
    assert summary["quality_passed"] is True
    assert summary["quality_checks"] == 8
