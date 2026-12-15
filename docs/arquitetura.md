# Arquitetura da Plataforma IoT Industrial — Entrega 1 (Fundação)

Este documento descreve a arquitetura da **Plataforma de Integração de Dados IoT** para monitoramento de linhas de produção industrial, implementada inicialmente com foco na **Entrega 1 (Fundação)**.

## 1. Visão Geral e Fluxo de Dados

Na Entrega 1, o simulador gera eventos contínuos ou em lote representando a operação de linhas, máquinas, peças e sensores industriais (temperatura, vibração e pressão), distribuindo cada tipo de dado para o armazenamento mais adequado ao seu padrão de leitura e escrita (**Persistência Poliglota**).

```mermaid
flowchart LR
    sim["Simulador IoT (Python)"] -->|"Catalogo e configuracoes"| mongo["MongoDB (Document)"]
    sim -->|"Ultimo estado e contadores (TTL)"| redis["Redis (Key-Value)"]
    sim -->|"Serie temporal por sensor"| cass["Cassandra (Wide-Column)"]
    sim -->|"Topologia e dependencias"| neo4j["Neo4j (Graph)"]
    sim -->|"Dados brutos particionados"| minio["MinIO / S3 Local (Camada Bronze)"]

    subgraph futuro["Evolucao prevista (Entregas 2 e 3)"]
        spark["Spark (Bronze -> Silver -> Gold)"]
        airflow["Airflow (Orquestracao)"]
        kafka["Kafka (Streaming e Alertas)"]
    end

    minio -.->|"Entrega 2"| spark
    airflow -.->|"Entrega 2"| spark
    sim -.->|"Entrega 3"| kafka
```

## 2. Persistência Poliglota: Papel de Cada Banco

| Tecnologia | Categoria NoSQL / Storage | O que armazena | Padrão de acesso principal | Justificativa (CAP / PACELC) |
| :--- | :--- | :--- | :--- | :--- |
| **MongoDB** | Document Store | Catálogo flexível de linhas, máquinas, sensores, especificações e resumo recente | Busca por `machine_id`, `line_id`, `status` e filtros por atributos variáveis | Schema flexível para equipamentos heterogêneos; modelo CP/PC-EC garante consistência no catálogo |
| **Redis** | Key-Value (In-memory) | Última leitura conhecida por sensor, contagem de leituras e alertas ativos | `GET`/`SET`/`HGETALL` por chave exata em latência sub-milissegundo | TTL automático evita crescimento infinito de estado efêmero |
| **Cassandra** | Wide-Column | Histórico operacional de séries temporais de leituras por sensor e dia | Escrita intensiva + leitura por faixa temporal (`sensor_id` + `bucket_date`) | Modelo AP/PA-EL ideal para alta taxa de escrita (`append-heavy`) e escala linear |
| **Neo4j** | Graph Database | Topologia física (`Linha -> Maquina -> Sensor`), peças usadas (`USA`) e dependências (`DEPENDE_DE`) | Travessias multi-hop para análise de impacto e causa raiz | Evita `JOIN`s recursivos ao responder quais máquinas param se uma peça falhar |
| **MinIO** | Object Storage (S3) | Histórico bruto imutável na camada **Bronze** | Escrita em lote/particionada para reprocessamento e analytics (Silver/Gold) | Baixo custo conceitual, formatos abertos e preservação integral do dado bruto (ELT) |

## 3. Modelagem NoSQL Orientada a Consultas (Query-First)

### 3.1 MongoDB (`iot_catalog`)
- **Coleção `machines`**: usa **Embedding** para `specs` (atributos técnicos variáveis) e **Subset Pattern + Computed Pattern** para `recent_alerts` (máximo de 10 alertas recentes, evitando *Unbounded Arrays*) e `metrics_summary` (`total_readings`, `anomaly_count`, `last_reading_at`).
- **Coleção `sensors`**: usa **Extended Reference** embutindo `machine_name` e `line_id` para responder consultas de página do sensor em 1 única query sem `$lookup`.
- **Índices criados (regra ESR — Equality, Sort, Range):**
  - `machines`: índice único em `machine_id`, índice composto `{line_id: 1, status: 1, updated_at: -1}`.
  - `sensors`: índice único em `sensor_id`, índice composto `{machine_id: 1, sensor_type: 1, status: 1}`.

### 3.2 Redis (Estado Rápido e TTL)
- `sensor:latest:<sensor_id>` (Hash): última temperatura, vibração, pressão, status e timestamp com **TTL de 3600s**.
- `sensor:count:<sensor_id>:<YYYYMMDD>` (String/Contador): contador diário atômico via `INCR` com **TTL de 86400s**.
- `alert:active:<machine_id>` (Hash): último alerta de anomalia detectado com **TTL de 1800s**.

### 3.3 Cassandra (`iot_timeseries`)
- **Tabela `sensor_readings_by_day`**:
  - **Partition Key composta:** `((sensor_id, bucket_date))` — o bucket diário evita partições ilimitadas quando um sensor envia leituras por meses.
  - **Clustering Key:** `event_ts DESC` — otimiza consultas de "últimas leituras do sensor no dia".
  - **TTL padrão da tabela:** 30 dias (`default_time_to_live = 2592000`) para controle de ciclo de vida operacional, já que o histórico definitivo fica na camada Bronze do MinIO.

### 3.4 Neo4j (Topologia e Análise de Impacto)
- **Nós (Labels):** `Linha`, `Maquina`, `Sensor`, `Peca`, `Alerta`.
- **Relacionamentos:**
  - `(:Linha)-[:CONTEM]->(:Maquina)`
  - `(:Maquina)-[:TEM_SENSOR]->(:Sensor)`
  - `(:Maquina)-[:USA]->(:Peca)`
  - `(:Maquina)-[:DEPENDE_DE]->(:Maquina)`
  - `(:Sensor)-[:GEROU]->(:Alerta)`
- **Consultas principais:** listar todos os sensores de uma linha e atravessar até 3 níveis de `DEPENDE_DE` para descobrir máquinas impactadas pela falha de uma peça ou máquina upstream.

## 4. Camada Bronze no MinIO (Object Storage)

Seguindo o padrão Medalhão, os dados são gravados na camada Bronze **no formato original enriquecido apenas com metadados técnicos de ingestão** (`ingested_at`, `batch_id`, `source`), sem descartar anomalias ou registros fora de faixa (o saneamento acontecerá na Silver na Entrega 2).

Estrutura do bucket `iot-datalake`:

```text
s3://iot-datalake/
└── bronze/
    └── sensors/
        └── year=2026/
            └── month=11/
                └── day=23/
                    └── hour=11/
                        └── readings_<batch_id>.jsonl
```

Cada lote gera uma chave determinística por `batch_id`, permitindo reprocessamento idempotente sem duplicar arquivos para o mesmo lote.

## 5. Evolução da Arquitetura — Entrega 2 (Lakehouse, Spark, Airflow e Dashboard)

Na **Entrega 2 (Pipeline)**, a camada Bronze passa a alimentar um **Data Lakehouse** completo utilizando **Apache Iceberg** sobre o MinIO (`s3a://iot-datalake/warehouse`), processado por **Apache Spark**, orquestrado pelo **Apache Airflow** e exibido em um **dashboard básico**.

```mermaid
flowchart LR
    bronze["MinIO Bronze (JSONL bruto)"] -->|"Spark: limpeza e deduplicacao"| silver["Silver Iceberg (iot.silver.sensor_readings)"]
    silver -->|"Spark: agregacoes de negocio"| gold["Gold Iceberg (metricas por maquina e linha)"]
    gold -->|"SQL / Leitura"| dash["Dashboard Basico (Streamlit)"]
    airflow["Apache Airflow (DAG)"] -.->|"Orquestra em ordem"| bronze
    airflow -.->|"Executa job"| silver
    airflow -.->|"Executa job"| gold
```

### Papel de cada camada adicional na Entrega 2
- **Silver (`iot.silver.sensor_readings` — Iceberg):** lê os JSONLs da Bronze, aplica tipagem estrita (`timestamp`, `double`), remove duplicadas por `reading_id`, valida limites e usa **Hidden Partitioning** por `days(event_ts)` com suporte a transações **ACID** e **Time Travel**.
- **Gold (`iot.gold.*` — Iceberg):** consolida tabelas analíticas prontas para consumo (ex.: média, mínimo, máximo e taxa de anomalias por máquina/hora e resumo diário por linha de produção).
- **Orquestração (Airflow):** garante execução automatizada, ordem de dependências (`ingestão → Silver → Gold`), retries em caso de falha e reprocessamento seguro (*backfill*).
- **Dashboard básico:** interface visual simples lendo a camada Gold para acompanhar saúde das máquinas e incidentes sem varrer os dados brutos da Bronze.

## 6. Evolução da Arquitetura — Entrega 3 (Streaming, Alertas e Qualidade)

Na **Entrega 3 (Integração Final)**, o simulador passa também a publicar eventos contínuos no **Apache Kafka** (modo **KRaft**), fechando o ciclo entre **tempo real (*Speed Layer*)**, **Lakehouse em lotes (*Batch Layer*)**, **alertas de anomalias** e **testes de qualidade de dados**.

```mermaid
flowchart LR
    sim["Simulador IoT (Streaming)"] -->|"Eventos JSON (chave: machine_id)"| kafkaRaw["Kafka: iot.sensors.raw"]
    sim -.->|"Contrato invalido / Erro persistente"| kafkaDlq["Kafka: iot.sensors.dlq"]

    kafkaRaw -->|"Consumer Group (Tempo Real)"| streamProc["Processador Streaming + Detector de Anomalias"]
    streamProc -->|"Alerta warning/critical"| kafkaAlerts["Kafka: iot.alerts.anomalies"]
    streamProc -->|"Estado e TTL"| redis["Redis (alert:active:*)"]
    streamProc -->|"Resumo de incidentes"| mongo["MongoDB (recent_alerts)"]
    streamProc -->|"Relacoes Sensor -> Alerta"| neo4j["Neo4j (Grafo)"]
    streamProc -->|"Micro-lotes raw"| minio["MinIO Bronze (JSONL)"]

    minio -->|"Spark + Airflow + Data Quality"| lakehouse["Silver & Gold (Apache Iceberg)"]
    lakehouse -->|"KPIs Analiticos"| dash["Dashboard Streamlit"]
    redis -->|"Alertas ao vivo"| dash
```

### Plano em Micro-Entregas da Entrega 3
1. **ADR 0005 e Arquitetura:** decisão do Kafka KRaft, tópicos (`iot.sensors.raw`, `iot.alerts.anomalies`, `iot.sensors.dlq`), resiliência e estratégia de qualidade.
2. **Infraestrutura Kafka no Docker:** container `kafka` em modo KRaft sem ZooKeeper + criação automática dos tópicos e smoke check de conexão.
3. **Produtor Streaming com Resiliência e Contrato:** publicação particionada por `machine_id`, validação Pydantic, retry com backoff e envio de falhas para `iot.sensors.dlq`.
4. **Consumidor Streaming e Alertas de Anomalias:** *consumer group* processando leituras em tempo real, emitindo alertas para `iot.alerts.anomalies` e atualizando Redis, MongoDB, Neo4j e MinIO Bronze.
5. **Testes de Qualidade de Dados (Data Quality):** suíte de checks automatizados validando invariantes nas camadas Bronze, Silver e Gold, integrada à DAG do Airflow.
6. **Dashboard Tempo Real, Documentação Final e Demonstração ao Vivo:** painel atualizado com alertas streaming, guia de apresentação passo a passo e fluxo único de demonstração ao vivo.

