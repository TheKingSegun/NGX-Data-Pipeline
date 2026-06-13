"""
NGX daily pipeline DAG.

Orchestrates the full flow once per trading day:
    fetch_prices  ->  load_to_warehouse  ->  dbt_run  ->  dbt_test

Things you should be ready to explain:
- Why a DAG and not a cron script: Airflow gives you dependency ordering,
  automatic retries with backoff, per-task logging, backfills over historical
  dates, and a UI showing exactly which task failed on which date. A cron script
  gives you none of that.
- catchup=False: we do not auto-backfill every missed day on first deploy. You
  trigger backfills deliberately. This avoids hammering the source on day one.
- The schedule uses a weekday cron because NGX does not trade on weekends.
- Each task is small and single-purpose so a retry re-runs only the failed step.
- {{ ds }} is Airflow's templated logical date (YYYY-MM-DD). It flows into every
  task so the whole run is pinned to one date and stays idempotent.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

# Make the ingestion package importable inside the Airflow container.
import sys
sys.path.insert(0, "/opt/airflow")

from ingestion.fetch_ngx_prices import run_ingestion
from ingestion.load_to_warehouse import run_load

# Tickers tracked. Edit this list to widen coverage. Kept in the DAG for clarity;
# in a larger project this would live in a config table or Airflow Variable.
NGX_TICKERS = [
    "DANGCEM", "MTNN", "GTCO", "ZENITHBANK", "ARADEL",
    "AIRTELAFRI", "BUACEMENT", "SEPLAT", "NESTLE", "STANBIC",
]

LAKE_ROOT = os.environ.get("LAKE_ROOT", "/opt/airflow/data/lake")
DBT_DIR = "/opt/airflow/dbt/ngx_warehouse"

default_args = {
    "owner": "david",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "retry_exponential_backoff": True,
    "depends_on_past": False,
}


def _ingest(**context) -> str:
    logical_date = context["ds"]
    path = run_ingestion(NGX_TICKERS, lake_root=LAKE_ROOT, logical_date=logical_date)
    # Push the written path to XCom so the load task knows what to read.
    context["ti"].xcom_push(key="parquet_path", value=path)
    return path


def _load(**context) -> int:
    logical_date = context["ds"]
    parquet_path = context["ti"].xcom_pull(task_ids="fetch_prices", key="parquet_path")
    return run_load(parquet_path=parquet_path, logical_date=logical_date)


with DAG(
    dag_id="ngx_daily_pipeline",
    description="Ingest NGX OHLCV, load to warehouse, transform with dbt",
    schedule="0 18 * * 1-5",  # 6pm on weekdays, after market close
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["ngx", "finance", "dbt", "bigquery"],
) as dag:

    fetch_prices = PythonOperator(
        task_id="fetch_prices",
        python_callable=_ingest,
    )

    load_to_warehouse = PythonOperator(
        task_id="load_to_warehouse",
        python_callable=_load,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_DIR} && dbt run --profiles-dir {DBT_DIR}",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_DIR} && dbt test --profiles-dir {DBT_DIR}",
    )

    fetch_prices >> load_to_warehouse >> dbt_run >> dbt_test
