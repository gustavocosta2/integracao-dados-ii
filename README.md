# Integração de Dados II — Projeto Integrador (Plataforma IoT)

Repositório do Projeto Integrador da disciplina **Integração de Dados II** (Ciência de Dados e Inteligência Artificial — PUC Minas, 2026/1).

## Arquitetura e Entregas

- Documentação completa da arquitetura: [docs/arquitetura.md](docs/arquitetura.md)
- Relatório técnico final: [docs/relatorio-tecnico-final.md](docs/relatorio-tecnico-final.md)
- Catálogo da fábrica (máquinas, peças, sensores e faixas): [docs/dominio-fabrica.md](docs/dominio-fabrica.md)
- Roteiro de apresentação e demonstração ao vivo: [docs/roteiro-demonstracao.md](docs/roteiro-demonstracao.md)
- Registros de Decisão Arquitetural (ADRs):
  - [ADR 0001 — Persistência Poliglota](docs/adr/0001-arquitetura-poliglota-iot.md)
  - [ADR 0002 — MinIO e Camada Bronze](docs/adr/0002-object-storage-minio-e-camada-bronze.md)
  - [ADR 0003 — Modelagem NoSQL e Índices](docs/adr/0003-modelagem-nosql-e-indices.md)
  - [ADR 0004 — Lakehouse com Apache Iceberg, Spark e Airflow](docs/adr/0004-lakehouse-iceberg-e-orquestracao.md)
  - [ADR 0005 — Streaming com Apache Kafka, Alertas e Qualidade](docs/adr/0005-streaming-kafka-alertas-qualidade.md)

### Entregas do Cronograma
1. **Entrega 1 — Fundação (Semana 5):** infraestrutura Docker (`MinIO`, `MongoDB`, `Redis`, `Cassandra`, `Neo4j`), simulador de sensores IoT, modelagem NoSQL orientada a consultas e ingestão idempotente na camada Bronze.
2. **Entrega 2 — Pipeline (Semana 10):** jobs Spark (`Bronze → Silver → Gold`), DAGs Airflow e dashboard básico.
3. **Entrega 3 — Integração Final (Semana 15):** pipeline streaming, alertas de anomalias, testes de qualidade, documentação completa e demonstração ao vivo.

## Visão Geral da Arquitetura

![Arquitetura Geral da Plataforma IoT Industrial](docs/imagens/arquitetura-geral.png)

## Visualização do Painel (Streamlit)

O dashboard consolidado consome a camada Gold (Apache Iceberg), alertas em tempo real no Kafka e Redis, impacto em grafo no Neo4j e histórico de snapshots Iceberg:

![Dashboard Streamlit com gráficos Altair da camada Gold](docs/imagens/streamlit-visao-geral.png)

## Pré-requisitos

- Docker e Docker Compose
- Python 3.11+

## Como Rodar a Entrega 1 (Passo a Passo)

1. **Copie o arquivo de variáveis de ambiente:**
   ```bash
   cp .env.example .env
   ```

2. **Suba os serviços no Docker:**
   ```bash
   docker compose up -d
   docker compose ps
   ```
   Aguarde até que todos os serviços (`id2-minio`, `id2-mongodb`, `id2-redis`, `id2-neo4j`, `id2-cassandra`) estejam rodando e saudáveis.

3. **Crie o ambiente virtual Python e instale as dependências:**
   ```bash
   python3.11 -m venv .venv
   source .venv/bin/activate
   pip install -e ".[dev]"
   ```

4. **Execute o simulador e a ingestão poliglota + Bronze:**
   ```bash
   python -m iot_platform.run_ingestion --count 5 --seed 42 --anomaly-rate 0.2
   ```

5. **Interfaces locais para inspeção visual:**
   - **MinIO Console (Camada Bronze e Warehouse Iceberg):** http://localhost:9001 (`minioadmin` / `minioadmin`)
   - **Neo4j Browser (Topologia em Grafo):** http://localhost:7474 (`neo4j` / `iot_neo4j_pass`)
   - **Spark Master UI (Cluster Spark):** http://localhost:18080
   - **Apache Airflow UI (Orquestração DAG):** http://localhost:18082 (`admin` / `admin`)
   - **Dashboard Streamlit (Camada Gold):** http://localhost:8501 (quando iniciado localmente)
   - **API REST FastAPI (Swagger UI):** http://localhost:8000/docs (quando iniciada localmente)
   - **Apache Kafka Broker (KRaft - Streaming):** `localhost:9092` (interno Docker: `kafka:29092`)

6. **Verificar Apache Spark + Iceberg lendo a camada Bronze (Entrega 2):**
   ```bash
   python -m iot_platform.check_spark_bronze
   ```

7. **Executar job Bronze → Silver (Apache Iceberg):**
   ```bash
   python -m iot_platform.jobs.bronze_to_silver
   ```

8. **Executar job Silver → Gold e queries analíticas (Apache Iceberg):**
   ```bash
   python -m iot_platform.jobs.silver_to_gold
   ```

9. **Orquestrar e validar o pipeline completo via Apache Airflow (Entrega 2):**
   - Acesse http://localhost:18082 (`admin` / `admin`) e dispare a DAG `iot_medallion_pipeline`, ou execute via CLI:
   ```bash
   docker exec id2-airflow airflow dags test iot_medallion_pipeline 2026-12-10
   ```

10. **Abrir o dashboard básico (Streamlit — Entrega 2):**
    ```bash
    streamlit run src/iot_platform/dashboard/app.py
    ```
    Acesse http://localhost:8501 no navegador para visualizar KPIs da camada Gold e alertas ativos no Redis.

11. **Criar e verificar tópicos no Apache Kafka (Entrega 3):**
    ```bash
    python -m iot_platform.streaming.kafka_admin
    ```

12. **Publicar leituras em streaming no Kafka (com validação de contrato, retry e DLQ):**
    ```bash
    python -m iot_platform.streaming.producer --count 5 --rounds 2 --interval 0.2
    ```

13. **Consumir streaming do Kafka, emitir alertas de anomalias e persistir em Bronze + NoSQL:**
    ```bash
    python -m iot_platform.streaming.consumer --max-messages 100 --consecutive-threshold 2
    ```

14. **Executar checks de qualidade de dados nas 3 camadas Medalhão (Bronze, Silver e Gold):**
    ```bash
    python -m iot_platform.quality.checks
    ```

15. **Executar a demonstração ao vivo completa com um único comando (Kafka → NoSQL/Bronze → Silver → Gold → Quality):**
    ```bash
    make demo
    # ou: python -m iot_platform.demo_live
    ```
    Por padrão injeta também `1` payload inválido para demonstrar o isolamento automático na DLQ (`iot.sensors.dlq`). Consulte o passo a passo da apresentação em [docs/roteiro-demonstracao.md](docs/roteiro-demonstracao.md) e veja os atalhos no [Makefile](Makefile).

16. **Subir a API REST FastAPI (Entrega 3 — Swagger + integração NoSQL/Kafka):**
    ```bash
    make api
    # ou: python -m iot_platform.api.app
    ```
    Acesse http://localhost:8000/docs para testar endpoints como `/machines`, `/sensors/S1/latest`, `/impact/P1` e `POST /readings`.

## Testes e Qualidade

- **Testes unitários e de regressão (sem precisar do Docker):**
  ```bash
  pytest tests/test_simulator.py tests/test_bronze_and_models.py -v
  ```
- **Testes de integração ponta a ponta (com `docker compose up -d` ativo):**
  ```bash
  RUN_INTEGRATION_TESTS=1 pytest -v
  ```
- **Lint e padronização:**
  ```bash
  ruff check src tests dags
  ```

## Fluxo Git do Repositório

Consulte as regras obrigatórias de branches, commits com emojis, PRs em português brasileiro e testes de regressão em [AGENTS.md](AGENTS.md).
