"""Dashboard Streamlit consumindo a camada Gold Apache Iceberg e alertas no Redis."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from iot_platform.dashboard import data_loader
from iot_platform.dashboard.data_loader import (
    compute_kpis,
    filter_machine_metrics,
    summarize_by_machine,
)
from iot_platform.simulator import default_factory_topology

st.set_page_config(
    page_title="Plataforma IoT - Camada Gold",
    page_icon="🏭",
    layout="wide",
)


@st.cache_data(ttl=60, show_spinner="Consultando tabelas Apache Iceberg da camada Gold...")
def load_cached_gold_data() -> tuple[pd.DataFrame, pd.DataFrame]:
    return data_loader.fetch_gold_frames()


@st.cache_data(ttl=15, show_spinner=False)
def load_cached_redis_alerts() -> pd.DataFrame:
    return data_loader.fetch_active_redis_alerts()


@st.cache_data(ttl=15, show_spinner=False)
def load_cached_kafka_alerts() -> pd.DataFrame:
    return data_loader.fetch_recent_kafka_alerts()


@st.cache_data(ttl=60, show_spinner=False)
def load_cached_silver_snapshots() -> pd.DataFrame:
    return data_loader.fetch_silver_snapshots()


@st.cache_data(ttl=30, show_spinner=False)
def load_cached_part_impact(part_id: str) -> pd.DataFrame:
    return data_loader.fetch_part_impact(part_id)


def render_dashboard() -> None:
    """Renderiza os indicadores, gráficos e tabelas do dashboard operacional."""
    topology = default_factory_topology()
    line_names = {line.line_id: line.name for line in topology.lines}
    machine_names = {machine.machine_id: machine.name for machine in topology.machines}

    st.title("🏭 Monitoramento Industrial IoT — Camada Gold (Iceberg)")
    st.caption(
        "Indicadores analíticos consolidados via Spark + Apache Iceberg no MinIO "
        "com estado rápido de alertas no Redis."
    )

    try:
        machine_df, line_df = load_cached_gold_data()
    except (RuntimeError, OSError) as exc:
        st.error(f"Não foi possível carregar os dados da camada Gold: {exc}")
        st.info(
            "Dica: garanta que `docker compose up -d` esteja ativo e rode "
            "`python -m iot_platform.jobs.silver_to_gold` (ou a DAG no Airflow)."
        )
        return

    alerts_df = load_cached_redis_alerts()
    kafka_alerts_df = load_cached_kafka_alerts()

    with st.sidebar:
        st.header("Filtros")
        line_options = ["Todas"] + sorted(machine_df["line_id"].dropna().unique().tolist())
        selected_line = st.selectbox(
            "Linha de Produção",
            line_options,
            format_func=lambda item: item if item == "Todas" else f"{item} — {line_names.get(item, item)}",
        )

        available_machines = machine_df
        if selected_line != "Todas":
            available_machines = machine_df[machine_df["line_id"] == selected_line]

        machine_options = ["Todas"] + sorted(
            available_machines["machine_id"].dropna().unique().tolist()
        )
        selected_machine = st.selectbox(
            "Máquina",
            machine_options,
            format_func=lambda item: (
                item if item == "Todas" else f"{item} — {machine_names.get(item, item)}"
            ),
        )

        sensor_options = ["Todos"] + sorted(
            available_machines["sensor_type"].dropna().unique().tolist()
        )
        selected_sensor = st.selectbox("Tipo de Sensor", sensor_options)

        if st.button("🔄 Atualizar dados", use_container_width=True):
            st.cache_data.clear()
            st.rerun()

    filtered_df = filter_machine_metrics(
        machine_df,
        line_id=selected_line,
        machine_id=selected_machine,
        sensor_type=selected_sensor,
    )
    kpis = compute_kpis(filtered_df)

    col1, col2, col3, col4, col5 = st.columns(5)
    col1.metric("Leituras Analisadas", f"{kpis['total_readings']}")
    col2.metric("Leituras Normais (OK)", f"{kpis['ok_count']}")
    col3.metric("Alertas Warning", f"{kpis['warning_count']}")
    col4.metric("Alertas Critical", f"{kpis['critical_count']}")
    col5.metric("Taxa de Anomalia", f"{kpis['anomaly_rate_pct']:.2f}%")

    st.divider()

    summary_df = summarize_by_machine(filtered_df)
    left_col, right_col = st.columns(2)

    with left_col:
        st.subheader("Taxa de Anomalia por Máquina e Sensor (%)")
        if summary_df.empty:
            st.info("Nenhum dado encontrado para os filtros selecionados.")
        else:
            chart_df = summary_df.copy()
            chart_df["alvo"] = chart_df["machine_id"] + " (" + chart_df["sensor_type"] + ")"
            st.bar_chart(chart_df.set_index("alvo")["taxa_anomalia_pct"])

    with right_col:
        st.subheader("Resumo Diário por Linha (Gold)")
        if line_df.empty:
            st.info("Sem registros na tabela `gold.line_daily_summary`.")
        else:
            display_lines = line_df.copy()
            display_lines["linha"] = display_lines["line_id"].map(
                lambda lid: f"{lid} — {line_names.get(lid, lid)}"
            )
            st.dataframe(
                display_lines[
                    [
                        "bucket_date",
                        "linha",
                        "active_machines",
                        "active_sensors",
                        "total_readings",
                        "warning_count",
                        "critical_count",
                        "anomaly_rate_pct",
                    ]
                ],
                use_container_width=True,
                hide_index=True,
            )

    st.subheader("Ranking Consolidado por Máquina e Sensor")
    if not summary_df.empty:
        ranking_df = summary_df.copy()
        ranking_df["maquina"] = ranking_df["machine_id"].map(
            lambda mid: f"{mid} — {machine_names.get(mid, mid)}"
        )
        st.dataframe(
            ranking_df[
                [
                    "line_id",
                    "maquina",
                    "sensor_type",
                    "leituras",
                    "anomalias",
                    "taxa_anomalia_pct",
                    "media_valor",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )

    st.subheader("Detalhamento Horário — `iot.gold.machine_hourly_metrics`")
    if not filtered_df.empty:
        st.dataframe(
            filtered_df[
                [
                    "bucket_hour",
                    "line_id",
                    "machine_id",
                    "sensor_type",
                    "unit",
                    "avg_value",
                    "min_value",
                    "max_value",
                    "total_readings",
                    "anomaly_rate_pct",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )

    st.subheader("Alertas em Tempo Real (Redis e Kafka)")
    rt_left, rt_right = st.columns(2)

    with rt_left:
        st.caption("Estado rápido ativo no Redis (`alert:active:*`)")
        if alerts_df.empty:
            st.success("Nenhum alerta ativo no Redis no momento (ou TTL de 30 min expirado).")
        else:
            st.dataframe(alerts_df, use_container_width=True, hide_index=True)

    with rt_right:
        st.caption("Eventos recentes no tópico Kafka `iot.alerts.anomalies`")
        if kafka_alerts_df.empty:
            st.info("Nenhum alerta publicado no tópico Kafka até o momento.")
        else:
            st.dataframe(kafka_alerts_df, use_container_width=True, hide_index=True)

    st.divider()
    st.subheader("Análise de Impacto (Neo4j) e Time Travel (Apache Iceberg)")
    graph_col, iceberg_col = st.columns(2)

    with graph_col:
        st.caption("Simulador de falha de peça — travessia multi-hop em grafo (`Neo4j`)")
        part_names = {part.part_id: f"{part.part_id} — {part.name} ({part.criticality})" for part in topology.parts}
        selected_part = st.selectbox(
            "Selecione uma peça crítica para simular falha:",
            list(part_names.keys()),
            format_func=lambda pid: part_names.get(pid, pid),
        )
        impact_df = load_cached_part_impact(selected_part)
        if impact_df.empty:
            st.info("Nenhum resultado de impacto retornado pelo Neo4j.")
        else:
            st.dataframe(impact_df, use_container_width=True, hide_index=True)

    with iceberg_col:
        st.caption("Histórico de versões ACID / Time Travel (`iot.silver.sensor_readings.snapshots`)")
        snapshots_df = load_cached_silver_snapshots()
        if snapshots_df.empty:
            st.info("Nenhum snapshot Iceberg encontrado na camada Silver.")
        else:
            st.dataframe(snapshots_df, use_container_width=True, hide_index=True)


if __name__ == "__main__":
    render_dashboard()
