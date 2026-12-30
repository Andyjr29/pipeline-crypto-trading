FROM apache/airflow:3.4.1-python3.12
RUN pip install --no-cache-dir "apache-airflow==3.4.1" "httpx>=0.27" "polars>=1.0" "duckdb>=1.0" "psycopg[binary]>=3.2"
WORKDIR /opt/airflow/project
COPY src src
COPY storage storage
COPY dags dags
USER root
RUN mkdir -p data && chown -R 50000:0 /opt/airflow/project && chmod -R g+rwX data storage
USER 50000:0
