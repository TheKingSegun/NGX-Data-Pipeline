-- Bootstraps the local Postgres warehouse fallback.
-- Creates a second logical database/schema so Airflow metadata and warehouse
-- data do not collide. Runs once on first container start.

CREATE DATABASE warehouse;
\connect warehouse

CREATE SCHEMA IF NOT EXISTS analytics;

-- Raw landing table the load task appends to in local mode.
CREATE TABLE IF NOT EXISTS raw_ngx_prices (
    trade_date DATE,
    ticker     TEXT,
    open       DOUBLE PRECISION,
    high       DOUBLE PRECISION,
    low        DOUBLE PRECISION,
    close      DOUBLE PRECISION,
    volume     BIGINT
);
