# Relatório Técnico Final — Plataforma de Integração de Dados IoT

**Instituição:** Pontifícia Universidade Católica de Minas Gerais (PUC Minas)  
**Curso:** Ciência de Dados e Inteligência Artificial  
**Disciplina:** Integração de Dados II  
**Professor:** Ricardo Carlini Sperandio  
**Autores:** Gustavo Costa e João Paulo  
**Período:** 2026/1

---

## Resumo

Este relatório apresenta o desenvolvimento completo do Projeto Integrador da disciplina de Integração de Dados II. O trabalho implementa uma plataforma ponta a ponta para ingestão, processamento, armazenamento e visualização de dados gerados por sensores industriais simulados (temperatura, vibração e pressão). Ao longo de três entregas progressivas, integraram-se bancos NoSQL orientados a consultas (MongoDB, Redis, Cassandra e Neo4j), Object Storage (MinIO), tabelas analíticas em Apache Iceberg com Apache Spark, orquestração com Apache Airflow, mensageria em tempo real com Apache Kafka (modo KRaft), API REST em FastAPI, verificações automatizadas de qualidade de dados e painel interativo em Streamlit. Todos os componentes executam em ambiente local reprodutível via Docker Compose e são validados por 39 testes automatizados.

---

## 1. Introdução e Objetivo

Em ambientes industriais monitorados por sensores, dados operacionais são gerados continuamente em formatos e ritmos distintos. Uma única máquina gera leituras pontuais que precisam disparar alertas imediatos caso ultrapassem limites físicos, ao mesmo tempo em que o histórico acumulado deve ser preservado para cálculo de indicadores horários e auditorias posteriores. Além disso, falhas em componentes individuais podem comprometer outras máquinas conectadas em sequência na linha de produção.

O objetivo do projeto foi construir uma arquitetura de integração capaz de atender a esses diferentes padrões de leitura e escrita sem forçar todas as cargas de trabalho em um único banco de dados. Para tornar os experimentos concretos e reproduzíveis, foi modelada uma planta industrial simulada em Python ([`src/iot_platform/simulator.py`](../src/iot_platform/simulator.py)) contendo:

- **2 linhas de produção:** `L1` (Usinagem) e `L2` (Montagem);
- **4 máquinas encadeadas:** `M1` (Torno CNC 01), `M2` (Prensa Hidráulica 02), `M3` (Robô Solda 01) e `M4` (Estação Teste Final), com dependência sequencial `M1 -> M2 -> M3 -> M4`;
- **4 peças críticas:** `P1` (Rolamento Principal), `P2` (Compressor Hidráulico), `P3` (Correia de Transmissão) e `P4` (Válvula Solenoide);
- **6 sensores ativos:** `S1` a `S6`, emitindo medições com classificação automática em `ok`, `warning` (até 15% acima da faixa normal) e `critical` (acima dessa tolerância).

---

## 2. Arquitetura Geral da Solução

A plataforma combina uma camada rápida para eventos e alertas em tempo real (*Speed Layer*) com uma camada analítica em lotes (*Batch Layer*) estruturada no modelo Medalhão (Bronze, Silver e Gold). Toda a infraestrutura é orquestrada em 9 containers definidos no arquivo [`docker-compose.yml`](../docker-compose.yml): `id2-minio`, `id2-mongodb`, `id2-redis`, `id2-neo4j`, `id2-cassandra`, `id2-spark-master`, `id2-spark-worker`, `id2-airflow` e `id2-kafka`.

As principais escolhas arquiteturais foram documentadas antes da implementação em cinco Registros de Decisão Arquitetural (ADRs) no diretório `docs/adr/`:

1. **ADR 0001:** Persistência poliglota dividindo catálogo, cache, série temporal, grafo e dados brutos;
2. **ADR 0002:** Object Storage local compatível com S3 (MinIO) para a camada Bronze imutável;
3. **ADR 0003:** Modelagem NoSQL orientada às consultas principais e criação de índices ESR;
4. **ADR 0004:** Data Lakehouse com Apache Iceberg, PySpark e orquestração em Apache Airflow;
5. **ADR 0005:** Arquitetura orientada a eventos com Apache Kafka KRaft, DLQ e testes de qualidade.

A Figura 1 resume o fluxo macro entre todas as camadas da aplicação.

![Arquitetura Geral da Plataforma IoT Industrial](imagens/arquitetura-geral.png)  
*Figura 1: Visão macro da arquitetura integrando origem, streaming Kafka, bancos NoSQL, Lakehouse Iceberg e consumo.*

---

## 3. Entrega 1: Fundação, Modelagem NoSQL e Camada Bronze

Na primeira etapa foi construída a base de persistência poliglota em [`src/iot_platform/storage/`](../src/iot_platform/storage/). Cada armazenamento recebeu apenas os dados compatíveis com seu padrão de acesso:

| Tecnologia | Categoria | Dados armazenados | Estratégia de modelagem |
| :--- | :--- | :--- | :--- |
| **MongoDB** | Documento | Catálogo de máquinas, sensores e resumo recente | Índices compostos seguindo regra ESR (`IXSCAN` validado) e *Subset Pattern* limitando a lista `recent_alerts` a 10 itens |
| **Redis** | Chave-Valor | Última leitura por sensor, contadores diários e alertas ativos | Chaves exatas com expiração automática (`TTL 3600s` na última leitura, `86400s` nos contadores e `1800s` nos alertas) |
| **Cassandra** | Colunar | Histórico de séries temporais por sensor | Chave de partição composta `(sensor_id, bucket_date)` para limitar tamanho das partições, ordenação `event_ts DESC` e TTL de 30 dias |
| **Neo4j** | Grafo | Topologia física (`Linha`, `Maquina`, `Sensor`, `Peca`) e alertas | Travessias Cypher `[:DEPENDE_DE*1..3]` para análise de impacto em cascata |
| **MinIO (S3)** | Object Storage | Camada Bronze com leituras originais em JSONL | Particionamento temporal (`year/month/day/hour`) e chave determinística por `batch_id` para evitar duplicidade no reprocessamento |

A Figura 2 mostra o bucket `iot-datalake` no MinIO Console contendo a pasta `bronze/` (arquivos JSONL brutos) ao lado da pasta `warehouse/` gerada posteriormente pelo Lakehouse.

![Bucket iot-datalake no MinIO Console](imagens/minio-datalake.png)  
*Figura 2: Estrutura do bucket `iot-datalake` no MinIO Console separando camada Bronze e warehouse Iceberg.*

---

## 4. Entrega 2: Lakehouse com Apache Iceberg, Spark e Airflow

### 4.1 Camadas Silver e Gold em Apache Iceberg

Em vez de gravar arquivos Parquet isolados no Object Storage, adotou-se o **Apache Iceberg** (`org.apache.iceberg.spark.SparkCatalog`, tipo `hadoop`) sobre `s3a://iot-datalake/warehouse`. Essa camada de metadados garante transações ACID e registro de snapshots sem depender de um servidor Hive Metastore separado.

O processamento em PySpark 4.0.1 foi dividido em dois jobs:

- **Bronze para Silver ([`bronze_to_silver.py`](../src/iot_platform/jobs/bronze_to_silver.py)):** lê os arquivos JSONL da Bronze, aplica tipagem explícita (`timestamp` em UTC e `double`), descarta registros inválidos ou nulos e grava na tabela `iot.silver.sensor_readings` com particionamento oculto por dia (`days(event_ts)`). A escrita utiliza `MERGE INTO` por `reading_id`, tornando o job idempotente em caso de reexecução.
- **Silver para Gold ([`silver_to_gold.py`](../src/iot_platform/jobs/silver_to_gold.py)):** consolida duas tabelas prontas para consumo analítico: `iot.gold.machine_hourly_metrics` (média, mínimo, máximo, contagens por status e taxa de anomalia por hora/máquina/sensor) e `iot.gold.line_daily_summary` (resumo operacional diário por linha).

### 4.2 Orquestração no Apache Airflow

A execução em lote foi automatizada na DAG `iot_medallion_pipeline` ([`dags/iot_medallion_pipeline.py`](../dags/iot_medallion_pipeline.py)) com agendamento horário (`@hourly`), `max_active_runs=1` e até duas tentativas automáticas em caso de falha transitória. A cadeia completa executa cinco tarefas sequenciais, conforme exibido na Figura 3:

1. `ingest_bronze_and_nosql`: gera e persiste o lote na camada Bronze e nos bancos NoSQL;
2. `transform_bronze_to_silver`: executa o job Spark até a Silver Iceberg;
3. `aggregate_silver_to_gold`: calcula os agregados da camada Gold;
4. `validate_gold_outputs`: verifica presença de linhas e limites de taxa na Gold;
5. `run_data_quality_checks`: executa a suíte de qualidade nas três camadas.

![Grafo da DAG no Apache Airflow](imagens/airflow-dag.png)  
*Figura 3: Visão em grafo da DAG `iot_medallion_pipeline` no Apache Airflow mostrando as cinco etapas encadeadas.*

---

## 5. Entrega 3: Streaming Kafka, API REST, Qualidade e Visualização

### 5.1 Pipeline Streaming com Apache Kafka e Resiliência

Para reduzir a latência de detecção de falhas entre as execuções horárias do Airflow, foi adicionado o broker **Apache Kafka 3.9.0** em modo **KRaft** (sem ZooKeeper), utilizando três tópicos criados de forma idempotente por [`kafka_admin.py`](../src/iot_platform/streaming/kafka_admin.py):

- `iot.sensors.raw` (3 partições): recebe leituras em JSON particionadas por `machine_id`, preservando a ordem cronológica por máquina;
- `iot.alerts.anomalies` (3 partições): recebe eventos de alerta emitidos pelo consumidor;
- `iot.sensors.dlq` (1 partição): *Dead Letter Queue* para quarentena de mensagens corrompidas ou fora do contrato.

O produtor ([`producer.py`](../src/iot_platform/streaming/producer.py)) valida cada evento com o schema Pydantic `SensorReading` antes da publicação, aplica *retry* com *backoff* exponencial e utiliza um disjuntor simples (`SimpleCircuitBreaker`) contra quedas consecutivas do broker. Payloads inválidos são encaminhados para `iot.sensors.dlq` sem interromper o lote.

O consumidor ([`consumer.py`](../src/iot_platform/streaming/consumer.py)) mantém controle de sequência no `AnomalyTracker`: uma anomalia isolada gera evento `point_anomaly`, enquanto duas leituras anômalas consecutivas no mesmo sensor escalam o alerta para `persistent_anomaly` (`severity: critical`). Em paralelo, os micro-lotes válidos são persistidos de forma compartilhada no MinIO Bronze, MongoDB, Redis, Cassandra e Neo4j.

### 5.2 API REST em FastAPI

Para permitir integração externa via HTTP sobre as bases NoSQL e o barramento Kafka, foi criada uma API REST em [`src/iot_platform/api/app.py`](../src/iot_platform/api/app.py) utilizando FastAPI. Os principais endpoints são:

- `GET /health`: verifica disponibilidade da API e configurações;
- `GET /machines` e `GET /sensors`: consultam o catálogo armazenado no MongoDB;
- `GET /sensors/{sensor_id}/latest` e `GET /alerts/active`: leem o estado recente e alertas no Redis;
- `GET /sensors/{sensor_id}/history`: consulta séries temporais por data no Cassandra;
- `GET /impact/{part_id}`: executa a consulta de impacto em cascata no Neo4j;
- `POST /readings`: valida o payload recebido e publica no tópico `iot.sensors.raw` (HTTP `202`), ou direciona mensagens inválidas para `iot.sensors.dlq` (HTTP `422`).

A Figura 4 apresenta a documentação interativa gerada automaticamente no Swagger UI (`http://localhost:8000/docs`).

![Documentação Swagger UI da API REST](imagens/fastapi-swagger.png)  
*Figura 4: Endpoints REST documentados no Swagger UI da aplicação FastAPI.*

### 5.3 Qualidade de Dados e Suíte de Testes

As verificações automáticas em [`src/iot_platform/quality/checks.py`](../src/iot_platform/quality/checks.py) validam oito regras distribuídas pelas três camadas: existência de arquivos e campos obrigatórios na Bronze (2 checks); não nulidade de chaves, unicidade de `reading_id`, domínios válidos e valores numéricos finitos na Silver (4 checks); e consistência matemática na Gold (`ok_count + warning_count + critical_count == total_readings` e `min_value <= avg_value <= max_value`, 2 checks).

Além disso, a suíte em `tests/` conta com 39 testes cobrindo regras de negócio, regressões conhecidas, renderização de UI com `AppTest`, endpoints HTTP com `TestClient` e integração ponta a ponta contra todos os containers Docker. O fluxo em `.github/workflows/ci.yml` executa o linter (`ruff`) e os 29 testes offline automaticamente a cada Pull Request.

### 5.4 Dashboard Interativo em Streamlit

O painel em [`src/iot_platform/dashboard/app.py`](../src/iot_platform/dashboard/app.py) foi estruturado em quatro abas com gráficos interativos em Altair, mantendo tabelas brutas recolhidas em seções expansíveis:

1. **Visão Geral (Gold):** KPIs agregados, gráfico de barras horizontais da taxa de anomalia por máquina/sensor, distribuição de saúde por linha de produção e gráfico de área com faixa mínima, média e máxima horária (Figura 5);
2. **Tempo Real (Kafka + Redis):** cartões dos alertas ativos no Redis e gráfico de barras do volume de alertas consumidos do Kafka (Figura 6);
3. **Impacto em Grafo (Neo4j):** seletor interativo de peça crítica exibindo máquinas paradas em cascata;
4. **Time Travel (Iceberg):** gráfico temporal com o acumulado de registros por commit na tabela Silver.

![Aba Visão Geral do Dashboard Streamlit](imagens/streamlit-visao-geral.png)  
*Figura 5: Aba Visão Geral do dashboard Streamlit exibindo KPIs e gráficos Altair da camada Gold.*

![Aba Tempo Real do Dashboard Streamlit](imagens/streamlit-tempo-real.png)  
*Figura 6: Aba Tempo Real com alertas ativos no Redis e distribuição de alertas streaming no Kafka.*

---

## 6. Resultados Observados e Validação

Para facilitar a apresentação ao vivo e a reprodutibilidade do ambiente, o comando `make demo` ([`src/iot_platform/demo_live.py`](../src/iot_platform/demo_live.py)) executa as seis etapas integradas em sequência, incluindo a injeção intencional de 1 payload inválido para comprovar o isolamento na DLQ.

Os resultados verificados após as implementações finais foram:

- **Lint e estilo (`make lint`):** aprovação sem apontamentos via `ruff check src tests dags`.
- **Testes offline (`make test`):** 29 testes aprovados (e 10 testes de integração aguardando `RUN_INTEGRATION_TESTS=1`).
- **Suíte completa com Docker ativo (`make test-int`):** todos os 39 testes aprovados em 91,91s, cobrindo Kafka, MongoDB, Redis, Cassandra, Neo4j, MinIO, Spark Iceberg, Data Quality, Streamlit e FastAPI.
- **Execução real da demonstração (`make demo`):** publicação de eventos válidos em `iot.sensors.raw`, isolamento do payload inválido em `iot.sensors.dlq` (`stream_dlq: 1`), persistência poliglota, atualização das tabelas Silver e Gold e aprovação dos 8 checks de Data Quality (`passed=True`, `failed=0`).
- **Painel consolidado no Streamlit:** durante a inspeção visual registrada na Figura 5, o ambiente acumulava `3.936` leituras analisadas (`2.991` normais, `450` em atenção e `495` críticas, taxa média de anomalia de `24,01%`).

---

## 7. Dificuldades Encontradas e Lições Aprendidas

Durante a integração dos serviços surgiram desafios práticos relevantes de infraestrutura:

1. **Consumo de memória no container do Airflow:** nas primeiras execuções da DAG `iot_medallion_pipeline`, o job Spark `silver_to_gold` sofria queda de conexão Py4J devido ao limite de 3 GB do container somado aos 4 *workers* padrão do webserver Airflow. A solução foi configurar `AIRFLOW__WEBSERVER__WORKERS=1`, `AIRFLOW__SCHEDULER__PARSING_PROCESSES=1` e reduzir `SPARK_DRIVER_MEMORY=512m` no `docker-compose.yml`.
2. **Isolamento de ambientes e conflito de portas:** mantendo outro projeto acadêmico ativo na mesma máquina Docker, verificou-se a necessidade de ajustar portas expostas (`18080`, `18082` e `7078` para Spark e Airflow) e usar `mem_limit` explícito em cada serviço para conviver com estabilidade.
3. **Desenvolvimento incremental e testes de regressão:** dividir as três entregas em micro-entregas com branches a partir de `develop`, Pull Requests revisáveis e testes automatizados facilitou isolar falhas pontuais sem regredir partes já validadas.

---

## 8. Conclusão e Referências

O projeto atingiu integralmente os objetivos propostos para as três entregas do cronograma. A separação entre ingestão em tempo real (Kafka + Redis + FastAPI), armazenamento poliglota orientado a consultas (MongoDB, Cassandra e Neo4j) e processamento analítico transacional (Spark + Apache Iceberg no MinIO), somada à orquestração no Airflow e às verificações automáticas de qualidade, resultou em uma plataforma coesa, testada e simples de demonstrar por meio de atalhos no `Makefile` (`make up`, `make demo`, `make api` e `make dashboard`).

### Referências do Repositório

- Arquitetura detalhada e diagramas Mermaid: [`docs/arquitetura.md`](arquitetura.md)
- Catálogo da fábrica e regras de sensores: [`docs/dominio-fabrica.md`](dominio-fabrica.md)
- Roteiro de apresentação ao vivo: [`docs/roteiro-demonstracao.md`](roteiro-demonstracao.md)
- Registros de Decisão Arquitetural: [`docs/adr/`](adr/) (`0001` a `0005`)
- Guia de execução rápida: [`README.md`](../README.md)
