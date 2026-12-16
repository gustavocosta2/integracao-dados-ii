"""Testes unitários, de UI (AppTest) e integração para o dashboard Streamlit."""

from __future__ import annotations

import os
from datetime import UTC, date, datetime
from pathlib import Path

import pandas as pd
import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from iot_platform.dashboard.data_loader import (
    compute_kpis,
    fetch_active_redis_alerts,
    fetch_gold_frames,
    fetch_part_impact,
    fetch_recent_kafka_alerts,
    fetch_silver_snapshots,
    filter_machine_metrics,
    format_impact_rows,
    summarize_by_machine,
)


def _sample_gold_frames() -> tuple[pd.DataFrame, pd.DataFrame]:
    machine_df = pd.DataFrame(
        [
            {
                "bucket_hour": datetime(2026, 12, 10, 12, tzinfo=UTC),
                "line_id": "L1",
                "machine_id": "M1",
                "sensor_type": "temperatura",
                "unit": "C",
                "avg_value": 58.5,
                "min_value": 45.0,
                "max_value": 82.0,
                "total_readings": 10,
                "ok_count": 8,
                "warning_count": 1,
                "critical_count": 1,
                "anomaly_rate_pct": 20.0,
            },
            {
                "bucket_hour": datetime(2026, 12, 10, 12, tzinfo=UTC),
                "line_id": "L2",
                "machine_id": "M4",
                "sensor_type": "vibracao",
                "unit": "mm/s",
                "avg_value": 4.2,
                "min_value": 1.0,
                "max_value": 8.0,
                "total_readings": 10,
                "ok_count": 6,
                "warning_count": 3,
                "critical_count": 1,
                "anomaly_rate_pct": 40.0,
            },
        ]
    )
    line_df = pd.DataFrame(
        [
            {
                "bucket_date": date(2026, 12, 10),
                "line_id": "L1",
                "active_machines": 1,
                "active_sensors": 1,
                "total_readings": 10,
                "ok_count": 8,
                "warning_count": 1,
                "critical_count": 1,
                "anomaly_rate_pct": 20.0,
            },
            {
                "bucket_date": date(2026, 12, 10),
                "line_id": "L2",
                "active_machines": 1,
                "active_sensors": 1,
                "total_readings": 10,
                "ok_count": 6,
                "warning_count": 3,
                "critical_count": 1,
                "anomaly_rate_pct": 40.0,
            },
        ]
    )
    return machine_df, line_df


def test_filter_kpis_and_summary_for_dashboard() -> None:
    machine_df, _ = _sample_gold_frames()

    kpis_all = compute_kpis(machine_df)
    assert kpis_all == {
        "total_readings": 20,
        "ok_count": 14,
        "warning_count": 4,
        "critical_count": 2,
        "anomaly_count": 6,
        "anomaly_rate_pct": 30.0,
        "active_machines": 2,
    }

    filtered = filter_machine_metrics(machine_df, line_id="L2", machine_id="Todas", sensor_type="Todos")
    assert len(filtered) == 1
    assert filtered.loc[0, "machine_id"] == "M4"

    summary = summarize_by_machine(machine_df)
    assert summary.loc[0, "machine_id"] == "M4"
    assert summary.loc[0, "taxa_anomalia_pct"] == 40.0

    empty_kpis = compute_kpis(machine_df.iloc[0:0])
    assert empty_kpis["total_readings"] == 0
    assert empty_kpis["anomaly_rate_pct"] == 0.0

    impact_df = format_impact_rows(
        "P1",
        [
            {"maquina_origem": "M1", "maquinas_dependentes": ["M4", "M2", "M3"]},
            {"maquina_origem": "M3", "maquinas_dependentes": ["M4"]},
        ],
    )
    assert impact_df.loc[0, "maquinas_dependentes"] == "M2, M3, M4"
    assert impact_df.loc[0, "total_maquinas_afetadas"] == 4
    assert impact_df.loc[1, "total_maquinas_afetadas"] == 2


def test_streamlit_app_renders_without_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    sample_machine, sample_line = _sample_gold_frames()
    sample_alerts = pd.DataFrame(
        [
            {
                "machine_id": "M4",
                "sensor_id": "S6",
                "sensor_type": "vibracao",
                "value": "7.8",
                "status": "critical",
                "event_ts": "2026-12-10T12:00:00+00:00",
            }
        ]
    )

    sample_kafka_alerts = pd.DataFrame(
        [
            {
                "machine_id": "M4",
                "sensor_id": "S6",
                "sensor_type": "vibracao",
                "value": 7.8,
                "severity": "critical",
                "alert_type": "persistent_anomaly",
                "consecutive_anomalies": 2,
                "event_ts": "2026-12-10T12:00:00+00:00",
            }
        ]
    )

    sample_snapshots = pd.DataFrame(
        [
            {
                "committed_at": "2026-12-16 14:00:00",
                "snapshot_id": "1234567890",
                "operation": "append",
                "added_records": "30",
                "total_records": "30",
            }
        ]
    )
    sample_impact = pd.DataFrame(
        [
            {
                "part_id": "P1",
                "maquina_origem": "M1",
                "maquinas_dependentes": "M2, M3, M4",
                "total_maquinas_afetadas": 4,
            }
        ]
    )

    st.cache_data.clear()
    monkeypatch.setattr(
        "iot_platform.dashboard.data_loader.fetch_gold_frames",
        lambda: (sample_machine, sample_line),
    )
    monkeypatch.setattr(
        "iot_platform.dashboard.data_loader.fetch_active_redis_alerts",
        lambda: sample_alerts,
    )
    monkeypatch.setattr(
        "iot_platform.dashboard.data_loader.fetch_recent_kafka_alerts",
        lambda: sample_kafka_alerts,
    )
    monkeypatch.setattr(
        "iot_platform.dashboard.data_loader.fetch_silver_snapshots",
        lambda: sample_snapshots,
    )
    monkeypatch.setattr(
        "iot_platform.dashboard.data_loader.fetch_part_impact",
        lambda part_id: sample_impact,
    )

    app_path = Path(__file__).resolve().parents[1] / "src" / "iot_platform" / "dashboard" / "app.py"
    at = AppTest.from_file(app_path, default_timeout=15)
    at.run()

    assert not at.exception
    assert at.metric[0].value == "20"
    assert at.metric[4].value == "30.00%"
    st.cache_data.clear()


@pytest.mark.skipif(
    os.getenv("RUN_INTEGRATION_TESTS", "0") != "1",
    reason="Defina RUN_INTEGRATION_TESTS=1 com MinIO/Gold populados para validar o dashboard.",
)
def test_fetch_gold_frames_and_redis_alerts_integration() -> None:
    machine_df, line_df = fetch_gold_frames()
    alerts_df = fetch_active_redis_alerts()
    kafka_alerts_df = fetch_recent_kafka_alerts()
    snapshots_df = fetch_silver_snapshots()
    impact_df = fetch_part_impact("P1")

    assert not machine_df.empty
    assert not line_df.empty
    assert not snapshots_df.empty
    assert not impact_df.empty
    assert {"machine_id", "anomaly_rate_pct", "avg_value"}.issubset(machine_df.columns)
    assert {"line_id", "anomaly_rate_pct"}.issubset(line_df.columns)
    assert {"machine_id", "sensor_id", "status"}.issubset(alerts_df.columns)
    assert {"machine_id", "severity", "alert_type"}.issubset(kafka_alerts_df.columns)
    assert {"snapshot_id", "operation"}.issubset(snapshots_df.columns)
    assert "M1" in impact_df["maquina_origem"].tolist()
