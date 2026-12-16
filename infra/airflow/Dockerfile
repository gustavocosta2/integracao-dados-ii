FROM apache/airflow:2.10.4-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/airflow/db /opt/airflow/.ivy2 \
    && chown -R airflow:0 /opt/airflow/db /opt/airflow/.ivy2

USER airflow
RUN pip install --no-cache-dir \
    "boto3>=1.34.0" \
    "cassandra-driver>=3.29.1" \
    "kafka-python-ng>=2.2.2" \
    "neo4j>=5.20.0" \
    "pydantic>=2.7.0" \
    "pymongo>=4.7.0" \
    "pyspark==4.0.1" \
    "python-dotenv>=1.0.1" \
    "redis>=5.0.0"
