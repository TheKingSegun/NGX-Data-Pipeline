# NGX Daily Data Pipeline

An end-to-end data engineering pipeline that ingests daily price data for Nigerian
Exchange (NGX) equities, lands it in a partitioned data lake, loads it into a cloud
data warehouse, and transforms it into analytics-ready tables. Orchestrated with
Apache Airflow, transformed with dbt, warehoused in BigQuery, and fully
containerised with Docker Compose.

Built to run locally on a single machine while writing to BigQuery in the cloud,
with a fully-local Postgres fallback so it runs with zero cloud setup.

---

## Architecture

```
                    ┌──────────────────────── Airflow (Docker) ────────────────────────┐
                    │                                                                   │
  NGX source  ───►  │  fetch_prices  ──►  load_to_warehouse  ──►  dbt run  ──►  dbt test │
   (yfinance)       │       │                    │                   │                   │
                    │       ▼                    ▼                   ▼                   │
                    │  Parquet lake         raw.ngx_prices      analytics marts          │
                    │  dt=YYYY-MM-DD        (partitioned)       (staging + fct_ tables)   │
                    └───────────────────────────────────────────────────────────────────┘
                                                 │
                                                 ▼
                                    BigQuery  (or local Postgres)
                                                 │
                                                 ▼
                                     BI / dashboards / analysis
```

Flow, one run per trading day:

1. **fetch_prices** pulls OHLCV for the tracked tickers and writes a single
   date-partitioned Parquet file to the lake. Idempotent: a retry overwrites the
   same partition instead of appending duplicates.
2. **load_to_warehouse** reads that partition and loads it into `raw.ngx_prices`,
   clearing the date first so re-runs never double-count.
3. **dbt run** builds the staging view and the two mart tables.
4. **dbt test** asserts data-quality contracts (uniqueness, not-null) and fails
   the run if they break.

---

## Stack

| Layer | Tool | Why |
|---|---|---|
| Orchestration | Apache Airflow 2.9 (LocalExecutor) | Dependency ordering, retries, backfills, per-task logs and a UI |
| Ingestion | Python, pandas, pyarrow | Pull source data, land partitioned Parquet |
| Warehouse | Google BigQuery | Serverless columnar warehouse, date-partitioned tables |
| Transformation | dbt (BigQuery + Postgres adapters) | Versioned, tested SQL transformations with lineage |
| Containerisation | Docker, Docker Compose | One-command reproducible local stack |
| Local fallback | PostgreSQL 15 | Run the whole thing with no cloud account |

---

## Data models

**Raw** (`raw.ngx_prices`): unmodified source landed as-is, partitioned by `trade_date`.

**Staging** (`stg_ngx_prices`): typed, cleaned, deduplicated. One row per ticker per
trading day. View, not table, because it is cheap to recompute and always reflects raw.

**Marts:**
- `fct_daily_ticker_metrics`: per-ticker daily return, 7-day and 30-day moving
  averages, and 30-day rolling volatility. Computed with window functions
  partitioned by ticker.
- `fct_daily_market_summary`: one row per day. Market breadth (advancers vs
  decliners), average return, and total volume.

---

## Running it

### Prerequisites
- Docker and Docker Compose
- (Optional) A GCP project with BigQuery enabled and a service-account key, if you
  want the cloud warehouse instead of the local Postgres fallback

### Quick start (fully local, no cloud)

```bash
git clone https://github.com/TheKingSegun/ngx-data-pipeline.git
cd ngx-data-pipeline
cp .env.example .env          # leave GCP_PROJECT empty to use Postgres
docker compose build
docker compose up airflow-init
docker compose up -d
```

Open the Airflow UI at http://localhost:8080 (admin / admin). Unpause
`ngx_daily_pipeline` and trigger a run, or backfill a date range:

```bash
docker compose exec airflow-scheduler \
  airflow dags backfill ngx_daily_pipeline -s 2024-01-02 -e 2024-01-31
```

### With BigQuery

1. Put your service-account key at `config/gcp-key.json` (gitignored).
2. Set `GCP_PROJECT` and the dataset vars in `.env`.
3. Create the `raw` and `analytics` datasets in BigQuery.
4. `docker compose up -d` and trigger the DAG. dbt targets BigQuery by default;
   the Postgres fallback is `dbt run --target postgres`.

### Install dbt packages (first run)

```bash
docker compose exec airflow-scheduler \
  bash -lc "cd /opt/airflow/dbt/ngx_warehouse && dbt deps"
```

---

## Design decisions worth knowing

- **Idempotency at every layer.** Lake partitions overwrite by date; warehouse
  loads delete-then-append by date. A retried or backfilled run produces the same
  result as a clean run. This is the single most important property of a reliable
  pipeline.
- **Raw stays raw.** No cleaning on ingest or load. All logic lives in dbt, where
  it is versioned and tested. If the source schema changes, you fix staging once.
- **Small, single-purpose tasks.** A failure retries only the broken step, not the
  whole pipeline.
- **catchup=False.** No surprise backfill of every historical date on first deploy.
  Backfills are explicit.
- **One image, two warehouses.** The same Docker image runs against BigQuery or
  Postgres, switched by a single env var. Lets the project demo in the cloud and
  run in CI or offline.

## Scaling beyond the demo

This runs on one machine with `LocalExecutor`. For production scale you would move
to `CeleryExecutor` or `KubernetesExecutor` with separate workers, externalise the
ticker list to a config table or Airflow Variables, add a streaming path for
intraday data, and wire dbt artifacts into a docs site for lineage.

---

## Repository layout

```
ngx-data-pipeline/
├── dags/                        Airflow DAG definition
├── ingestion/                   fetch + load Python modules
├── dbt/ngx_warehouse/           dbt project (staging + marts + tests)
├── config/                      warehouse init SQL, gcp key (gitignored)
├── Dockerfile                   Airflow image + project deps + dbt
├── docker-compose.yml           local stack
├── requirements.txt             ingestion dependencies
└── .env.example                 configuration template
```
