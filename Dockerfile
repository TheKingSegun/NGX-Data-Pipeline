# Extend the official Airflow image with our ingestion deps and dbt.
# Pinning the Airflow version matters: Airflow + provider compatibility is strict,
# and an unpinned base image will eventually break your build silently.
FROM apache/airflow:2.9.2-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
 && apt-get clean && rm -rf /var/lib/apt/lists/*

USER airflow

# Project ingestion/load dependencies
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# dbt with both adapters so you can target BigQuery or Postgres from the same image
RUN pip install --no-cache-dir \
    dbt-core==1.8.2 \
    dbt-bigquery==1.8.2 \
    dbt-postgres==1.8.2
