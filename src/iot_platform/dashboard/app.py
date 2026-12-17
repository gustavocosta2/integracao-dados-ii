"""Dashboard Streamlit com gráficos Altair consumindo Gold (Iceberg), Redis, Kafka e Neo4j."""

from __future__ import annotations

import altair as alt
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
    page_title="Plataforma IoT - Lakehouse & Streaming",
    page_icon="🏭",
    layout="wide",
)

st.markdown(
    """
    <style>
    div[data-testid="stMetric"] {
        background: rgba(15, 23, 42, 0.04);
        border: 1px solid rgba(148, 163, 184, 0.25);
        border-radius: 12px;
        padding: 12px 16px;
    }
    </style>
    """,
    unsafe_allow_html=True,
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


def _render_gold_tab(
    filtered_df: pd.DataFrame,
    line_df: pd.DataFrame,
    summary_df: pd.DataFrame,
    line_names: dict[str, str],
    machine_names: dict[str, str],
) -> None:
    """Renderiza gráficos analíticos da camada Gold e mantém tabelas brutas recolhidas."""
    left_col, right_col = st.columns(2)

    with left_col:
        st.subheader("Taxa de Anomalia por Máquina e Sensor")
        if summary_df.empty:
            st.info("Nenhum dado encontrado para os filtros selecionados.")
        else:
            chart_df = summary_df.copy()
            chart_df["alvo"] = chart_df["machine_id"] + " (" + chart_df["sensor_type"] + ")"
            bars = (
                alt.Chart(chart_df)
                .mark_bar(cornerRadiusEnd=6)
                .encode(
                    x=alt.X("taxa_anomalia_pct:Q", title="Taxa de Anomalia (%)", scale=alt.Scale(domain=[0, 100])),
                    y=alt.Y("alvo:N", sort="-x", title=None),
                    color=alt.Color(
                        "taxa_anomalia_pct:Q",
                        scale=alt.Scale(domain=[0, 25, 60], range=["#10b981", "#f59e0b", "#ef4444"]),
                        legend=None,
                    ),
                    tooltip=[
                        alt.Tooltip("line_id:N", title="Linha"),
                        alt.Tooltip("machine_id:N", title="Máquina"),
                        alt.Tooltip("sensor_type:N", title="Sensor"),
                        alt.Tooltip("leituras:Q", title="Leituras"),
                        alt.Tooltip("anomalias:Q", title="Anomalias"),
                        alt.Tooltip("taxa_anomalia_pct:Q", title="Taxa (%)", format=".2f"),
                    ],
                )
                .properties(height=280)
            )
            labels = bars.mark_text(align="left", baseline="middle", dx=6).encode(
                text=alt.Text("taxa_anomalia_pct:Q", format=".1f"),
                color=alt.value("#64748b"),
            )
            st.altair_chart(bars + labels, width="stretch")

    with right_col:
        st.subheader("Distribuição de Saúde por Linha de Produção")
        if line_df.empty:
            st.info("Sem registros na tabela `gold.line_daily_summary`.")
        else:
            line_totals = line_df.groupby("line_id", as_index=False)[
                ["ok_count", "warning_count", "critical_count"]
            ].sum()
            line_totals["linha"] = line_totals["line_id"].map(
                lambda lid: f"{lid} — {line_names.get(lid, lid)}"
            )
            melted = line_totals.melt(
                id_vars=["linha"],
                value_vars=["ok_count", "warning_count", "critical_count"],
                var_name="status",
                value_name="leituras",
            )
            status_labels = {
                "ok_count": "Normal (OK)",
                "warning_count": "Atenção (Warning)",
                "critical_count": "Crítico (Critical)",
            }
            melted["status_label"] = melted["status"].map(status_labels)
            stacked = (
                alt.Chart(melted)
                .mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4)
                .encode(
                    x=alt.X("linha:N", title=None, axis=alt.Axis(labelAngle=0)),
                    y=alt.Y("leituras:Q", title="Quantidade de Leituras"),
                    color=alt.Color(
                        "status_label:N",
                        title="Status",
                        scale=alt.Scale(
                            domain=["Normal (OK)", "Atenção (Warning)", "Crítico (Critical)"],
                            range=["#10b981", "#f59e0b", "#ef4444"],
                        ),
                    ),
                    tooltip=["linha:N", "status_label:N", "leituras:Q"],
                )
                .properties(height=280)
            )
            st.altair_chart(stacked, width="stretch")

    st.subheader("Comportamento Horário dos Sensores (Média com Faixa Mínima e Máxima)")
    if filtered_df.empty:
        st.info("Sem registros horários para exibir no gráfico.")
    else:
        ts_df = filtered_df.copy()
        ts_df["serie"] = ts_df["machine_id"] + " · " + ts_df["sensor_type"]
        ts_df["bucket_hour_str"] = ts_df["bucket_hour"].astype(str)
        band = (
            alt.Chart(ts_df)
            .mark_area(opacity=0.18)
            .encode(
                x=alt.X("bucket_hour_str:N", title="Janela Horária (UTC)", axis=alt.Axis(labelAngle=-20)),
                y=alt.Y("min_value:Q", title="Valor Medido"),
                y2="max_value:Q",
                color=alt.Color("serie:N", title="Máquina · Sensor"),
            )
        )
        line_chart = (
            alt.Chart(ts_df)
            .mark_line(point=True, strokeWidth=2.5)
            .encode(
                x=alt.X("bucket_hour_str:N", title="Janela Horária (UTC)"),
                y=alt.Y("avg_value:Q", title="Valor Medido"),
                color=alt.Color("serie:N", title="Máquina · Sensor"),
                tooltip=[
                    alt.Tooltip("bucket_hour_str:N", title="Hora"),
                    alt.Tooltip("serie:N", title="Série"),
                    alt.Tooltip("min_value:Q", title="Mínimo", format=".2f"),
                    alt.Tooltip("avg_value:Q", title="Média", format=".2f"),
                    alt.Tooltip("max_value:Q", title="Máximo", format=".2f"),
                    alt.Tooltip("unit:N", title="Unidade"),
                ],
            )
        )
        st.altair_chart((band + line_chart).properties(height=280), width="stretch")

    with st.expander("📋 Ver tabelas detalhadas da camada Gold (Iceberg)"):
        if not summary_df.empty:
            ranking_df = summary_df.copy()
            ranking_df["maquina"] = ranking_df["machine_id"].map(
                lambda mid: f"{mid} — {machine_names.get(mid, mid)}"
            )
            st.caption("Ranking Consolidado por Máquina e Sensor")
            st.dataframe(
                ranking_df[
                    ["line_id", "maquina", "sensor_type", "leituras", "anomalias", "taxa_anomalia_pct", "media_valor"]
                ],
                width="stretch",
                hide_index=True,
            )
        if not filtered_df.empty:
            st.caption("Métricas Horárias (`iot.gold.machine_hourly_metrics`)")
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
                width="stretch",
                hide_index=True,
            )


def _render_realtime_tab(
    alerts_df: pd.DataFrame,
    kafka_alerts_df: pd.DataFrame,
    machine_names: dict[str, str],
) -> None:
    """Exibe cartões de alertas ativos no Redis e gráficos de alertas streaming do Kafka."""
    rt_left, rt_right = st.columns(2)

    with rt_left:
        st.subheader("Alertas Ativos no Redis (TTL 30 min)")
        if alerts_df.empty:
            st.success("Nenhum alerta ativo no Redis no momento.")
        else:
            for _, row in alerts_df.iterrows():
                mid = str(row["machine_id"])
                status = str(row["status"]).upper()
                title = f"{mid} — {machine_names.get(mid, mid)}"
                with st.container(border=True):
                    c1, c2 = st.columns([3, 1])
                    c1.markdown(f"**{title}** · Sensor `{row['sensor_id']}` ({row['sensor_type']})")
                    c1.caption(f"Valor medido: `{row['value']}` · {row['event_ts']}")
                    if status == "CRITICAL":
                        c2.error(status)
                    else:
                        c2.warning(status)

    with rt_right:
        st.subheader("Volume de Alertas Streaming (Kafka)")
        if kafka_alerts_df.empty:
            st.info("Nenhum alerta publicado no tópico `iot.alerts.anomalies` até o momento.")
        else:
            grouped = (
                kafka_alerts_df.groupby(["machine_id", "severity"], as_index=False)
                .size()
                .rename(columns={"size": "quantidade"})
            )
            kafka_chart = (
                alt.Chart(grouped)
                .mark_bar(cornerRadiusTopLeft=5, cornerRadiusTopRight=5)
                .encode(
                    x=alt.X("machine_id:N", title="Máquina", axis=alt.Axis(labelAngle=0)),
                    y=alt.Y("quantidade:Q", title="Alertas Emitidos"),
                    color=alt.Color(
                        "severity:N",
                        title="Severidade",
                        scale=alt.Scale(domain=["warning", "critical"], range=["#f59e0b", "#ef4444"]),
                    ),
                    tooltip=["machine_id:N", "severity:N", "quantidade:Q"],
                )
                .properties(height=280)
            )
            st.altair_chart(kafka_chart, width="stretch")

            with st.expander("📋 Ver últimos eventos de `iot.alerts.anomalies`"):
                st.dataframe(kafka_alerts_df, width="stretch", hide_index=True)


def _render_neo4j_tab(topology, machine_names: dict[str, str]) -> None:
    """Exibe simulação visual de impacto em cascata via Neo4j."""
    st.subheader("Simulador de Falha de Peça e Cascata na Planta (Neo4j)")
    part_names = {
        part.part_id: f"{part.part_id} — {part.name} (criticidade: {part.criticality})"
        for part in topology.parts
    }
    selected_part = st.selectbox(
        "Selecione uma peça crítica para simular falha:",
        list(part_names.keys()),
        format_func=lambda pid: part_names.get(pid, pid),
    )
    impact_df = load_cached_part_impact(selected_part)

    if impact_df.empty:
        st.info("Nenhum resultado de impacto retornado pelo Neo4j.")
        return

    chart = (
        alt.Chart(impact_df)
        .mark_bar(cornerRadiusEnd=6, color="#ef4444")
        .encode(
            x=alt.X("total_maquinas_afetadas:Q", title="Total de Máquinas Paradas (Origem + Cascata)"),
            y=alt.Y("maquina_origem:N", sort="-x", title="Máquina de Origem"),
            tooltip=["part_id:N", "maquina_origem:N", "maquinas_dependentes:N", "total_maquinas_afetadas:Q"],
        )
        .properties(height=180)
    )
    col_left, col_right = st.columns([1.15, 0.85])
    with col_left:
        st.altair_chart(chart, width="stretch")
    with col_right:
        for _, row in impact_df.iterrows():
            origin = str(row["maquina_origem"])
            dependents = str(row["maquinas_dependentes"])
            with st.container(border=True):
                st.markdown(f"**Origem:** `{origin}` — {machine_names.get(origin, origin)}")
                st.markdown(f"**Máquinas dependentes afetadas:** `{dependents}`")
                st.caption(f"Total parado: {int(row['total_maquinas_afetadas'])} máquinas")


def _render_timetravel_tab() -> None:
    """Exibe histórico visual de commits ACID / Time Travel do Apache Iceberg."""
    st.subheader("Histórico de Snapshots ACID / Time Travel (`iot.silver.sensor_readings`)")
    snapshots_df = load_cached_silver_snapshots()
    if snapshots_df.empty:
        st.info("Nenhum snapshot Iceberg encontrado na camada Silver.")
        return

    snap_chart_df = snapshots_df.sort_values("committed_at").copy()
    snap_chart_df["committed_label"] = snap_chart_df["committed_at"].astype(str)
    snap_chart_df["total_records_num"] = pd.to_numeric(snap_chart_df["total_records"], errors="coerce").fillna(0)
    snap_chart_df["added_records_num"] = pd.to_numeric(snap_chart_df["added_records"], errors="coerce").fillna(0)

    timeline = (
        alt.Chart(snap_chart_df)
        .mark_area(line={"color": "#2563eb", "strokeWidth": 2.5}, point=True, opacity=0.2, color="#2563eb")
        .encode(
            x=alt.X("committed_label:N", sort=None, title="Momento do Commit Iceberg", axis=alt.Axis(labelAngle=-20)),
            y=alt.Y("total_records_num:Q", title="Total Acumulado de Registros na Silver"),
            tooltip=[
                alt.Tooltip("committed_label:N", title="Commit"),
                alt.Tooltip("snapshot_id:N", title="Snapshot ID"),
                alt.Tooltip("operation:N", title="Operação"),
                alt.Tooltip("added_records_num:Q", title="Adicionados"),
                alt.Tooltip("total_records_num:Q", title="Total"),
            ],
        )
        .properties(height=250)
    )
    st.altair_chart(timeline, width="stretch")

    with st.expander("📋 Ver IDs de snapshots para auditoria e Time Travel"):
        st.dataframe(snapshots_df, width="stretch", hide_index=True)


def render_dashboard() -> None:
    """Renderiza os indicadores, gráficos e abas interativas do dashboard operacional."""
    topology = default_factory_topology()
    line_names = {line.line_id: line.name for line in topology.lines}
    machine_names = {machine.machine_id: machine.name for machine in topology.machines}

    st.title("🏭 Monitoramento Industrial IoT — Lakehouse & Streaming")
    st.caption(
        "Visualização analítica da camada Gold (Apache Iceberg), alertas em tempo real "
        "(Kafka + Redis) e topologia em grafo (Neo4j)."
    )

    try:
        machine_df, line_df = load_cached_gold_data()
    except (RuntimeError, OSError) as exc:
        st.error(f"Não foi possível carregar os dados da camada Gold: {exc}")
        st.info(
            "Dica: garanta que `docker compose up -d` esteja ativo e rode "
            "`make demo` ou `python -m iot_platform.jobs.silver_to_gold`."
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

        if st.button("🔄 Atualizar dados", width="stretch"):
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

    summary_df = summarize_by_machine(filtered_df)

    tab_gold, tab_rt, tab_neo4j, tab_iceberg = st.tabs(
        [
            "📊 Visão Geral (Gold)",
            "⚡ Tempo Real (Kafka + Redis)",
            "🕸️ Impacto em Grafo (Neo4j)",
            "⏱️ Time Travel (Iceberg)",
        ]
    )

    with tab_gold:
        _render_gold_tab(filtered_df, line_df, summary_df, line_names, machine_names)
    with tab_rt:
        _render_realtime_tab(alerts_df, kafka_alerts_df, machine_names)
    with tab_neo4j:
        _render_neo4j_tab(topology, machine_names)
    with tab_iceberg:
        _render_timetravel_tab()


if __name__ == "__main__":
    render_dashboard()
