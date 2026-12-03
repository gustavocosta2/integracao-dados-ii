# ADR 0004: Apache Iceberg, Spark e Airflow para o Lakehouse (Entrega 2)

- **Status:** Aceito
- **Data:** 2026-12-02
- **Entrega:** Entrega 2 — Pipeline

## Contexto

Na Entrega 1 preservamos as leituras brutas dos sensores em arquivos JSONL particionados na camada Bronze do MinIO (`bronze/sensors/...`). Para a Entrega 2, precisamos transformar esses arquivos brutos em tabelas analíticas confiáveis (**Silver** e **Gold**), suportar reprocessamento seguro, histórico de versões, orquestração automatizada e consumo por um dashboard básico.

Gravar apenas arquivos Parquet soltos em Object Storage resolve o custo e a leitura colunar, mas traz limitações clássicas de Data Lakes tradicionais: ausência de transações ACID (leitores podem ver escritas parciais), risco ao evoluir schema e impossibilidade nativa de *Time Travel* ou `MERGE`/deduplicação atômica.

## Decisão

1. **Formato de Tabela Aberto (Table Format): Apache Iceberg** sobre Parquet armazenado no MinIO (`s3a://iot-datalake/warehouse`):
   - **Catálogo local:** `org.apache.iceberg.spark.SparkCatalog` com tipo `hadoop` apontando para o bucket no MinIO, evitando dependência de Hive Metastore ou AWS Glue no ambiente local, mantendo portabilidade futura para REST Catalog ou Nessie.
   - **Particionamento oculto (*Hidden Partitioning*):** `days(event_ts)` na tabela Silver, permitindo consultas naturais por intervalo de data com *partition pruning* automático.
2. **Motor de Processamento: Apache Spark (PySpark / Spark SQL)** para os jobs `Bronze → Silver` e `Silver → Gold`, garantindo escalabilidade e integração nativa com Iceberg.
3. **Orquestração: Apache Airflow** para encadear ingestão Bronze, transformação Silver, agregação Gold e validações de qualidade em DAGs idempotentes com retries.
4. **Consumo Analítico: Dashboard básico (Streamlit)** consultando as tabelas da camada Gold e consultas demonstrativas em Spark SQL.

## Alternativas Consideradas

- **Parquet puro sem Table Format:** mais simples na configuração inicial, mas sem transações ACID, sem *Time Travel* e com deduplicação manual mais frágil.
- **Delta Lake:** excelente integração com Spark, porém historicamente mais centrado no ecossistema Databricks/Spark; o Apache Iceberg oferece governança aberta (Apache) e maior neutralidade entre múltiplos motores (Spark, DuckDB, Trino, StarRocks), além de alinhar com a adoção do mesmo formato em outro projeto acadêmico do grupo.
- **Apache Hudi:** mais forte para cenários *streaming-first* com *upserts* contínuos em CDC, o que não é o foco principal desta etapa batch (Silver/Gold).

## Consequências

- **Positivas:** garantia de transações ACID via snapshots imutáveis, *Time Travel* para auditoria e rollback, *Schema Evolution* segura, deduplicação confiável na Silver e independência de fornecedor (*vendor-neutral*).
- **Negativas / Trade-offs:** exige configuração do pacote `iceberg-spark-runtime` e conector S3A (`hadoop-aws`) no Spark, além de manutenção periódica futura (`expire_snapshots` e compactação de arquivos pequenos).
