# ADR 0005: Arquitetura Event-Driven com Apache Kafka, Alertas e Qualidade (Entrega 3)

- **Status:** Aceito
- **Data:** 2026-12-15
- **Entrega:** Entrega 3 — Integração Final (Semana 15)

## Contexto

Nas Entregas 1 e 2 construímos a **persistência poliglota** (MongoDB, Redis, Cassandra, Neo4j e MinIO) e o **Data Lakehouse em lotes** (Apache Iceberg com jobs Spark Bronze → Silver → Gold orquestrados pelo Apache Airflow e visualizados no Streamlit).

Entretanto, sensores industriais em uma fábrica precisam de reação quase instantânea (*near real-time*) quando uma máquina ultrapassa limites de temperatura, vibração ou pressão. Processar apenas em lotes horários no Airflow deixa uma janela de latência alta para detecção de incidentes, além de não exercer os conceitos de arquitetura orientada a eventos (*event-driven*), contratos de payload, padrões de resiliência e testes automatizados de qualidade de dados previstos na **Entrega 3**.

## Decisão

1. **Barramento de Eventos: Apache Kafka em modo KRaft (sem ZooKeeper)** rodando em container Docker leve na rede do projeto:
   - Elimina a dependência do ZooKeeper (reduzindo consumo de RAM e complexidade operacional), mantendo compatibilidade total com produtores, consumidores, *consumer groups* e partições padrão Kafka.
   - **Tópicos definidos:**
     - `iot.sensors.raw`: recebe eventos de leitura dos sensores em JSON particionados por `machine_id` (preservando a ordenação cronológica de eventos de cada máquina).
     - `iot.alerts.anomalies`: recebe alertas enriquecidos quando leituras `warning` ou `critical` são detectadas ou persistem em sequência por máquina.
     - `iot.sensors.dlq` (*Dead Letter Queue*): recebe eventos com contrato inválido ou falhas persistentes após *retries*, evitando travar a fila principal (*poison pill*).
2. **Arquitetura Lambda / Event-Driven complementar ao Lakehouse:**
   - **Speed Layer (Kafka + Consumidor Streaming):** processa eventos contínuos, atualiza estado rápido e alertas ativos no **Redis**, registra histórico de incidentes no **MongoDB** e grafo de falhas no **Neo4j**, além de gravar micro-lotes na camada **Bronze (MinIO)**.
   - **Batch Layer (Spark + Iceberg + Airflow):** continua consolidando **Bronze → Silver → Gold** com deduplicação ACID, histórico completo e agregações analíticas.
3. **Padrões de Resiliência e Contrato:**
   - Validação estrita de schema/contrato antes do processamento com modelos Pydantic (`SensorReading`).
   - *Retry* com *exponential backoff* na publicação/consumo e isolamento de mensagens corrompidas em `iot.sensors.dlq`.
4. **Qualidade de Dados Automatizada (Data Quality):**
   - Verificações programáticas nas camadas **Bronze**, **Silver** e **Gold** (completude, unicidade de `reading_id`, limites físicos e consistência matemática dos KPIs `ok + warning + critical == total_readings`), executadas tanto na suíte de testes quanto na DAG do Airflow.
5. **Visualização e Demonstração ao Vivo:**
   - Evolução do dashboard Streamlit com visão de eventos e alertas em tempo real, acompanhada de roteiro reprodutível para apresentação final.

## Alternativas Consideradas

- **Kafka + ZooKeeper separado:** arquitetura legada do Kafka 2.x; consome dois containers e mais memória RAM sem benefícios para o projeto local, já que KRaft é o padrão oficial atual do Apache Kafka.
- **Polling direto no Cassandra/MinIO:** simula streaming com consultas periódicas, mas acopla produtor e consumidor, não demonstra *consumer groups*, particionamento por chave nem DLQ.
- **RabbitMQ / Redis Streams:** validariam mensageria simples, porém o cronograma da disciplina destaca especificamente **Apache Kafka** (tópicos, partições, produtores, consumidores e *consumer groups*).

## Consequências

- **Positivas:** integração realista entre camada rápida (*streaming*) e camada analítica (*Lakehouse* Iceberg), isolamento de falhas via DLQ, testes objetivos de qualidade nas três camadas e demonstração clara de ponta a ponta.
- **Negativas / Trade-offs:** exige controle cuidadoso da heap JVM do Kafka no Docker (configurada de forma enxuta) e atenção para manter os contratos de schema sincronizados entre produtor, consumidor e camada Bronze.
