FROM apache/airflow:2.10.5

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow
RUN pip install --no-cache-dir \
    boto3 \
    duckdb \
    openpyxl \
    pyyaml \
    pyarrow \
    sqlglot \
    clickhouse-connect \
    "psycopg[binary]" \
    pyspark==4.1.0
