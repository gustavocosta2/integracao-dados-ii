"""Carregamento e transformações analíticas para o dashboard Streamlit."""

from __future__ import annotations

import json
import logging
from typing import Any

import pandas as pd
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from neo4j.exceptions import Neo4jError
from py4j.protocol import Py4JError
from redis.exceptions import RedisError

from iot_platform.config import Settings
from iot_platform.spark_session import build_spark_session
from iot_platform.storage.neo4j_repo import Neo4jTopologyRepository
from iot_platform.storage.redis_repo import RedisStateRepository

logger = logging.getLogger(__name__)

ALERT_COLUMNS = ["machine_id", "sensor_id", "sensor_type", "value", "status", "event_ts"]
KAFKA_ALERT_COLUMNS = [
    "machine_id",
    "sensor_id",
    "sensor_type",
    "value",
    "severity",
    "alert_type",
    "consecutive_anomalies",
    "event_ts",
]
SNAPSHOT_COLUMNS = [
    "committed_at",
    "snapshot_id",
    "operation",
    "added_records",
    "total_records",
]
IMPACT_COLUMNS = [
    "part_id",
    "maquina_origem",
    "maquinas_dependentes",
    "total_maquinas_afetadas",
]


def _normalize_numeric_columns(df: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    """Converte colunas numéricas (incluindo Decimal do Spark) para float/int nativos."""
    result = df.copy()
    for col in columns:
        if col in result.columns:
            result[col] = pd.to_numeric(result[col], errors="coerce")
    return result


def fetch_gold_frames(settings: Settings | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Lê as tabelas Apache Iceberg da camada Gold e retorna DataFrames Pandas."""
    resolved = settings or Settings()
    spark = build_spark_session("iot-dashboard-gold-reader", resolved)
    spark.sparkContext.setLogLevel("WARN")
    catalog = resolved.iceberg_catalog

    try:
        machine_table = f"{catalog}.gold.machine_hourly_metrics"
        line_table = f"{catalog}.gold.line_daily_summary"

        if not spark.catalog.tableExists(machine_table) or not spark.catalog.tableExists(
            line_table
        ):
            raise RuntimeError(
                "Tabelas da camada Gold ainda não existem. "
                "Execute `python -m iot_platform.jobs.silver_to_gold` ou rode a DAG no Airflow."
            )

        machine_df = spark.table(machine_table).toPandas()
        line_df = spark.table(line_table).toPandas()
    except (Py4JError, OSError) as exc:
        raise RuntimeError(f"Erro ao consultar tabelas Iceberg no MinIO: {exc}") from exc
    finally:
        spark.stop()

    machine_df = _normalize_numeric_columns(
        machine_df,
        [
            "avg_value",
            "min_value",
            "max_value",
            "total_readings",
            "ok_count",
            "warning_count",
            "critical_count",
            "anomaly_rate_pct",
        ],
    )
    line_df = _normalize_numeric_columns(
        line_df,
        [
            "active_machines",
            "active_sensors",
            "total_readings",
            "ok_count",
            "warning_count",
            "critical_count",
            "anomaly_rate_pct",
        ],
    )
    if not machine_df.empty:
        machine_df = machine_df.sort_values(
            ["bucket_hour", "line_id", "machine_id", "sensor_type"],
            ascending=[False, True, True, True],
        ).reset_index(drop=True)
    if not line_df.empty:
        line_df = line_df.sort_values(["bucket_date", "line_id"], ascending=[False, True]).reset_index(
            drop=True
        )
    return machine_df, line_df


def fetch_active_redis_alerts(settings: Settings | None = None) -> pd.DataFrame:
    """Consulta alertas ativos armazenados no Redis (`alert:active:*`)."""
    resolved = settings or Settings()
    repo = RedisStateRepository(host=resolved.redis_host, port=resolved.redis_port)
    try:
        rows: list[dict[str, Any]] = []
        for key in repo.client.scan_iter("alert:active:*"):
            payload = repo.client.hgetall(key)
            if not payload:
                continue
            rows.append(
                {
                    "machine_id": key.rsplit(":", 1)[-1],
                    "sensor_id": payload.get("sensor_id", ""),
                    "sensor_type": payload.get("sensor_type", ""),
                    "value": payload.get("value", ""),
                    "status": payload.get("status", ""),
                    "event_ts": payload.get("event_ts", ""),
                }
            )
    except (RedisError, OSError) as exc:
        logger.warning("Nao foi possivel consultar alertas no Redis: %s", exc)
        return pd.DataFrame(columns=ALERT_COLUMNS)
    finally:
        repo.close()

    if not rows:
        return pd.DataFrame(columns=ALERT_COLUMNS)
    return pd.DataFrame(rows, columns=ALERT_COLUMNS).sort_values("machine_id").reset_index(drop=True)


def fetch_recent_kafka_alerts(
    settings: Settings | None = None,
    limit: int = 25,
    timeout_ms: int = 1200,
) -> pd.DataFrame:
    """Lê alertas recentes diretamente do tópico Kafka `iot.alerts.anomalies`."""
    resolved = settings or Settings()
    consumer: KafkaConsumer | None = None
    try:
        consumer = KafkaConsumer(
            resolved.kafka_topic_alerts,
            bootstrap_servers=list(resolved.kafka_bootstrap_servers),
            group_id=None,
            auto_offset_reset="earliest",
            consumer_timeout_ms=timeout_ms,
            request_timeout_ms=max(timeout_ms + 1000, 3000),
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        )
        rows: list[dict[str, Any]] = []
        for msg in consumer:
            if not isinstance(msg.value, dict):
                continue
            rows.append(
                {
                    "machine_id": msg.value.get("machine_id", ""),
                    "sensor_id": msg.value.get("sensor_id", ""),
                    "sensor_type": msg.value.get("sensor_type", ""),
                    "value": msg.value.get("value", ""),
                    "severity": msg.value.get("severity", ""),
                    "alert_type": msg.value.get("alert_type", ""),
                    "consecutive_anomalies": msg.value.get("consecutive_anomalies", 1),
                    "event_ts": msg.value.get("event_ts", ""),
                }
            )
    except (KafkaError, ValueError, OSError) as exc:
        logger.warning("Nao foi possivel consultar alertas no Kafka: %s", exc)
        return pd.DataFrame(columns=KAFKA_ALERT_COLUMNS)
    finally:
        if consumer is not None:
            consumer.close()

    if not rows:
        return pd.DataFrame(columns=KAFKA_ALERT_COLUMNS)
    recent_df = pd.DataFrame(rows[-limit:], columns=KAFKA_ALERT_COLUMNS)
    return recent_df.sort_values("event_ts", ascending=False).reset_index(drop=True)


def fetch_silver_snapshots(
    settings: Settings | None = None,
    limit: int = 15,
) -> pd.DataFrame:
    """Consulta histórico de snapshots Apache Iceberg (Time Travel) da camada Silver."""
    resolved = settings or Settings()
    spark = build_spark_session("iot-dashboard-snapshots", resolved)
    spark.sparkContext.setLogLevel("WARN")
    catalog = resolved.iceberg_catalog
    silver_table = f"{catalog}.silver.sensor_readings"

    try:
        if not spark.catalog.tableExists(silver_table):
            return pd.DataFrame(columns=SNAPSHOT_COLUMNS)

        rows = spark.sql(
            f"""
            SELECT committed_at,
                   CAST(snapshot_id AS STRING) AS snapshot_id,
                   operation,
                   summary['added-records'] AS added_records,
                   summary['total-records'] AS total_records
            FROM {silver_table}.snapshots
            ORDER BY committed_at DESC
            LIMIT {int(limit)}
            """
        ).collect()
        if not rows:
            return pd.DataFrame(columns=SNAPSHOT_COLUMNS)
        return pd.DataFrame([row.asDict() for row in rows], columns=SNAPSHOT_COLUMNS)
    except (Py4JError, OSError) as exc:
        logger.warning("Nao foi possivel consultar snapshots Iceberg: %s", exc)
        return pd.DataFrame(columns=SNAPSHOT_COLUMNS)
    finally:
        spark.stop()


def format_impact_rows(part_id: str, raw_impact: list[dict[str, Any]]) -> pd.DataFrame:
    """Formata resultados do grafo Neo4j para exibição tabular de impacto em cascata."""
    if not raw_impact:
        return pd.DataFrame(columns=IMPACT_COLUMNS)

    formatted: list[dict[str, Any]] = []
    for item in raw_impact:
        dependents = sorted(item.get("maquinas_dependentes") or [])
        formatted.append(
            {
                "part_id": part_id,
                "maquina_origem": item.get("maquina_origem", ""),
                "maquinas_dependentes": ", ".join(dependents) if dependents else "Nenhuma",
                "total_maquinas_afetadas": 1 + len(dependents),
            }
        )
    return pd.DataFrame(formatted, columns=IMPACT_COLUMNS).sort_values(
        "maquina_origem"
    ).reset_index(drop=True)


def fetch_part_impact(part_id: str, settings: Settings | None = None) -> pd.DataFrame:
    """Consulta no Neo4j máquinas afetadas direta e indiretamente pela falha de uma peça."""
    resolved = settings or Settings()
    repo = Neo4jTopologyRepository(
        uri=resolved.neo4j_uri,
        user=resolved.neo4j_user,
        password=resolved.neo4j_password,
    )
    try:
        raw_impact = repo.find_impacted_machines_by_part(part_id)
        return format_impact_rows(part_id, raw_impact)
    except (Neo4jError, OSError) as exc:
        logger.warning("Nao foi possivel consultar impacto no Neo4j: %s", exc)
        return pd.DataFrame(columns=IMPACT_COLUMNS)
    finally:
        repo.close()


def filter_machine_metrics(
    machine_df: pd.DataFrame,
    line_id: str | None = None,
    machine_id: str | None = None,
    sensor_type: str | None = None,
) -> pd.DataFrame:
    """Filtra o DataFrame Gold de métricas por linha, máquina e tipo de sensor."""
    if machine_df.empty:
        return machine_df.copy()

    mask = pd.Series(True, index=machine_df.index)
    filters = {
        "line_id": line_id,
        "machine_id": machine_id,
        "sensor_type": sensor_type,
    }
    for column, selected in filters.items():
        if selected and selected not in {"Todas", "Todos"}:
            mask &= machine_df[column] == selected
    return machine_df.loc[mask].reset_index(drop=True)


def compute_kpis(machine_df: pd.DataFrame) -> dict[str, int | float]:
    """Calcula KPIs consolidados a partir do recorte filtrado da tabela Gold."""
    if machine_df.empty:
        return {
            "total_readings": 0,
            "ok_count": 0,
            "warning_count": 0,
            "critical_count": 0,
            "anomaly_count": 0,
            "anomaly_rate_pct": 0.0,
            "active_machines": 0,
        }

    total = int(machine_df["total_readings"].sum())
    ok = int(machine_df["ok_count"].sum())
    warning = int(machine_df["warning_count"].sum())
    critical = int(machine_df["critical_count"].sum())
    anomalies = warning + critical
    rate = round((anomalies * 100.0) / total, 2) if total > 0 else 0.0

    return {
        "total_readings": total,
        "ok_count": ok,
        "warning_count": warning,
        "critical_count": critical,
        "anomaly_count": anomalies,
        "anomaly_rate_pct": rate,
        "active_machines": int(machine_df["machine_id"].nunique()),
    }


def summarize_by_machine(machine_df: pd.DataFrame) -> pd.DataFrame:
    """Agrupa leituras e taxa de anomalias por máquina e tipo de sensor para gráficos."""
    if machine_df.empty:
        return pd.DataFrame(
            columns=[
                "line_id",
                "machine_id",
                "sensor_type",
                "leituras",
                "anomalias",
                "taxa_anomalia_pct",
                "media_valor",
            ]
        )

    grouped = (
        machine_df.assign(
            _anomalies=machine_df["warning_count"] + machine_df["critical_count"],
            _weighted_sum=machine_df["avg_value"] * machine_df["total_readings"],
        )
        .groupby(["line_id", "machine_id", "sensor_type"], as_index=False)
        .agg(
            leituras=("total_readings", "sum"),
            anomalias=("_anomalies", "sum"),
            _weighted_sum=("_weighted_sum", "sum"),
        )
    )
    grouped["taxa_anomalia_pct"] = (
        (grouped["anomalias"] * 100.0) / grouped["leituras"].where(grouped["leituras"] > 0, 1)
    ).round(2)
    grouped["media_valor"] = (
        grouped["_weighted_sum"] / grouped["leituras"].where(grouped["leituras"] > 0, 1)
    ).round(3)
    grouped = grouped.drop(columns=["_weighted_sum"])
    return grouped.sort_values(
        ["taxa_anomalia_pct", "machine_id"], ascending=[False, True]
    ).reset_index(drop=True)
