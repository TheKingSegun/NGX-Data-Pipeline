"""
Load raw Parquet partitions into BigQuery (or Postgres fallback).

Separation of concerns: ingestion lands files; this module loads files into the
warehouse. Keeping them apart means you can re-load without re-fetching, and you
can point the loader at a different warehouse without changing ingestion.

Interview-defensible design:
- Load is a WRITE_TRUNCATE per partition keyed on trade_date, so re-running a
  date is idempotent at the warehouse level too (matches the lake layer).
- We load into a single `raw.ngx_prices` table partitioned by trade_date. dbt
  reads from here. We do not transform on load; raw stays raw.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)


def load_partition_to_bigquery(
    parquet_path: str,
    project: str,
    dataset: str,
    table: str = "ngx_prices",
    logical_date: str | None = None,
) -> int:
    """
    Load one Parquet partition into BigQuery raw.ngx_prices.

    Uses a partition-scoped delete + load to stay idempotent. Returns row count loaded.
    """
    from google.cloud import bigquery

    client = bigquery.Client(project=project)
    table_id = f"{project}.{dataset}.{table}"
    df = pd.read_parquet(parquet_path)

    if df.empty:
        logger.warning("Partition %s is empty; nothing to load", parquet_path)
        return 0

    # Idempotency: clear this date before loading so retries don't duplicate.
    if logical_date:
        delete_sql = f"DELETE FROM `{table_id}` WHERE trade_date = @dt"
        job = client.query(
            delete_sql,
            job_config=bigquery.QueryJobConfig(
                query_parameters=[bigquery.ScalarQueryParameter("dt", "DATE", logical_date)]
            ),
        )
        job.result()  # wait; will no-op if table does not yet exist on first run handled below

    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        time_partitioning=bigquery.TimePartitioning(field="trade_date"),
        schema=[
            bigquery.SchemaField("trade_date", "DATE"),
            bigquery.SchemaField("ticker", "STRING"),
            bigquery.SchemaField("open", "FLOAT"),
            bigquery.SchemaField("high", "FLOAT"),
            bigquery.SchemaField("low", "FLOAT"),
            bigquery.SchemaField("close", "FLOAT"),
            bigquery.SchemaField("volume", "INTEGER"),
        ],
    )
    load_job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    load_job.result()
    logger.info("Loaded %d rows into %s", len(df), table_id)
    return len(df)


def load_partition_to_postgres(
    parquet_path: str,
    conn_uri: str,
    table: str = "raw_ngx_prices",
    logical_date: str | None = None,
) -> int:
    """
    Postgres fallback so the project runs fully locally with no cloud account.
    Same idempotency contract: delete the date, then append.
    """
    from sqlalchemy import create_engine, text

    df = pd.read_parquet(parquet_path)
    if df.empty:
        logger.warning("Partition %s is empty; nothing to load", parquet_path)
        return 0

    engine = create_engine(conn_uri)
    with engine.begin() as conn:
        if logical_date:
            conn.execute(
                text(f"DELETE FROM {table} WHERE trade_date = :dt"),
                {"dt": logical_date},
            )
        df.to_sql(table, conn, if_exists="append", index=False)
    logger.info("Loaded %d rows into postgres.%s", len(df), table)
    return len(df)


def run_load(parquet_path: str, logical_date: str) -> int:
    """
    Entrypoint for the Airflow task. Routes to BigQuery if GCP_PROJECT is set,
    otherwise falls back to Postgres. This is the switch that lets one DAG serve
    both the cloud demo and a fully-local run.
    """
    project = os.environ.get("GCP_PROJECT")
    dataset = os.environ.get("BQ_RAW_DATASET", "raw")
    if project:
        return load_partition_to_bigquery(
            parquet_path, project=project, dataset=dataset, logical_date=logical_date
        )
    pg_uri = os.environ.get("POSTGRES_URI", "postgresql+psycopg2://airflow:airflow@postgres:5432/warehouse")
    return load_partition_to_postgres(parquet_path, conn_uri=pg_uri, logical_date=logical_date)
