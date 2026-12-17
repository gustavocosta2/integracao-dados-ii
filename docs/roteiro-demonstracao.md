# Roteiro de Demonstração ao Vivo — Plataforma IoT (Integracao de Dados II)

Este roteiro guia uma apresentação objetiva de **5 a 7 minutos** cobrindo as **Entregas 1, 2 e 3** em execução real.

## 1. Preparação Antes de Abrir a Tela (1 minuto antes)

No terminal, dentro da raiz do projeto:

```bash
source .venv/bin/activate
docker compose up -d --wait
docker compose ps
```

Deixe o dashboard Streamlit aberto em uma aba do terminal:

```bash
streamlit run src/iot_platform/dashboard/app.py
```

E deixe estas abas abertas no navegador:
- **Streamlit (Dashboard Final):** http://localhost:8501
- **API REST FastAPI (Swagger UI):** http://localhost:8000/docs (inicie com `make api`)
- **MinIO Console (Bronze e Iceberg Warehouse):** http://localhost:9001 (`minioadmin` / `minioadmin`)
- **Apache Airflow (Orquestração DAG):** http://localhost:18082 (`admin` / `admin`)
- **Neo4j Browser (Topologia e Alertas em Grafo):** http://localhost:7474 (`neo4j` / `iot_neo4j_pass`)
- **Spark Master UI (Cluster):** http://localhost:18080

---

## 2. Sequência Sugerida da Apresentação

### Bloco A — Contexto do Problema e Persistência Poliglota (Entrega 1)
- Explicar brevemente o cenário da planta industrial (**2 linhas, 4 máquinas, 4 peças críticas e 6 sensores** — detalhado em [dominio-fabrica.md](dominio-fabrica.md)).
- Mostrar no **Neo4j Browser** (`http://localhost:7474`) a topologia física e análise de impacto com uma query Cypher pronta:
  ```cypher
  MATCH (l:Linha)-[:CONTEM]->(m:Maquina)-[:TEM_SENSOR]->(s:Sensor)
  OPTIONAL MATCH (m)-[:DEPENDE_DE]->(u:Maquina)
  RETURN l, m, s, u
  ```
- Resumir o papel de cada banco: **MongoDB** (catálogo flexível + *Subset* de alertas), **Redis** (última leitura e alerta com TTL), **Cassandra** (série temporal por sensor/dia), **Neo4j** (dependências e impacto) e **MinIO** (dados brutos Bronze).

### Bloco B — Lakehouse Medallion, Spark, Iceberg e Airflow (Entrega 2)
- Mostrar no **MinIO Console** (`http://localhost:9001`):
  - Pasta `bronze/sensors/...`: arquivos JSONL imutáveis com metadados de ingestão (`_ingestion`).
  - Pasta `warehouse/`: tabelas **Apache Iceberg** (`silver/sensor_readings` com particionamento oculto por dia e transações ACID/`MERGE INTO`; `gold/machine_hourly_metrics` e `gold/line_daily_summary`).
- Mostrar no **Airflow** (`http://localhost:18082`) o grafo da DAG `iot_medallion_pipeline`:
  `ingest_bronze_and_nosql >> transform_bronze_to_silver >> aggregate_silver_to_gold >> validate_gold_outputs >> run_data_quality_checks`

### Bloco C — Streaming Kafka, Alertas, Data Quality e Demonstração ao Vivo (Entrega 3)
- Rodar no terminal o comando único (ou `make demo`) que executa todas as etapas em sequência ao vivo:
  ```bash
  make demo
  ```
- Explicar o que está acontecendo em tempo real nos logs `[1/6]` a `[6/6]`:
  1. Garantia dos 3 tópicos no **Apache Kafka (KRaft)**: `iot.sensors.raw`, `iot.alerts.anomalies` e `iot.sensors.dlq`.
  2. **Produtor Streaming** enviando leituras particionadas por `machine_id`, validando contrato Pydantic e **injetando propositalmente 1 evento corrompido** para mostrar o isolamento automático na DLQ (`iot.sensors.dlq`) sem travar o fluxo (`stream_dlq: 1`).
  3. **Consumidor Streaming** detectando anomalias pontuais e escalonando anomalias consecutivas (`persistent_anomaly`) para `iot.alerts.anomalies`, persistindo nos bancos NoSQL e MinIO Bronze.
  4. **Spark Bronze → Silver** e **Silver → Gold** atualizando as tabelas Iceberg.
  5. **Data Quality** validando 8 regras automáticas nas 3 camadas (`Bronze`, `Silver` e `Gold`).
- Clicar em **"🔄 Atualizar dados"** no **Streamlit** (`http://localhost:8501`) para mostrar ao vivo:
  - os novos KPIs da camada Gold (`Apache Iceberg`);
  - os alertas recentes vindos do Kafka e ativos no Redis;
  - o **simulador de impacto em grafo (Neo4j)** selecionando uma peça (ex.: `P1`) e o histórico de **Snapshots / Time Travel (Iceberg)**.
- Opcionalmente abrir o **Swagger UI da API REST** (`http://localhost:8000/docs`) para mostrar os endpoints integrados aos bancos (`GET /machines`, `GET /sensors/S1/latest`, `GET /impact/P1`) e envio de leitura direto para o Kafka via `POST /readings`.

### Bloco D — Testes Automatizados (Evidência de Qualidade)
- Mostrar rapidamente a execução da suíte completa de testes unitários, regressão, UI e integração:
  ```bash
  RUN_INTEGRATION_TESTS=1 pytest -v
  ```
