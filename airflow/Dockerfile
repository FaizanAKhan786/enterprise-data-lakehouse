FROM apache/airflow:2.10.4-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    default-jre-headless \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir \
    "psycopg[binary]>=3.1.18" \
    "pydantic>=2.7.0" \
    "pydantic-settings>=2.2.1" \
    "python-dotenv>=1.0.1" \
    "structlog>=24.1.0" \
    "pyyaml>=6.0.1" \
    "pyspark==3.5.3" \
    "delta-spark==3.2.1" \
    "dbt-core>=1.8.0" \
    "dbt-postgres>=1.8.0"
