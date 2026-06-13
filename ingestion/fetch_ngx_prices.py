"""
NGX stock data ingestion.

Pulls daily OHLCV (open, high, low, close, volume) data for a configurable list
of Nigerian Exchange (NGX) tickers and lands it as raw Parquet in the data lake
layer. Designed to be called by an Airflow task, one execution per logical date.

Design notes you should be able to explain in an interview:
- Ingestion is idempotent: re-running for the same date overwrites that date's
  partition rather than appending duplicates. This matters because Airflow can
  retry a failed task, and you never want a retry to double-count volume.
- Raw data is stored unmodified (schema-on-read). Cleaning and typing happen
  later in dbt, not here. This keeps the raw layer a faithful record of source.
- We fetch via yfinance as a stand-in source. NGX tickers on Yahoo use the
  ".LG" suffix (Lagos). Swap this function for a broker/NGX API later without
  touching anything downstream, because the output contract (the Parquet schema)
  stays the same.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)

# Output schema contract. Everything downstream depends on these column names.
RAW_COLUMNS = ["trade_date", "ticker", "open", "high", "low", "close", "volume"]


def fetch_ngx_ohlcv(tickers: list[str], start: str, end: str) -> pd.DataFrame:
    """
    Fetch daily OHLCV for the given NGX tickers between start and end (inclusive
    of start, exclusive of end, matching yfinance behaviour).

    Returns a long-format DataFrame matching RAW_COLUMNS. One row per
    ticker per trading day.
    """
    import yfinance as yf  # imported locally so the DAG can import this module cheaply

    frames: list[pd.DataFrame] = []
    for ticker in tickers:
        yahoo_symbol = f"{ticker}.LG"
        logger.info("Fetching %s (%s) from %s to %s", ticker, yahoo_symbol, start, end)
        raw = yf.download(yahoo_symbol, start=start, end=end, progress=False, auto_adjust=False)
        if raw.empty:
            logger.warning("No rows returned for %s; skipping", ticker)
            continue
        raw = raw.reset_index()
        df = pd.DataFrame(
            {
                "trade_date": pd.to_datetime(raw["Date"]).dt.date,
                "ticker": ticker,
                "open": raw["Open"].astype(float),
                "high": raw["High"].astype(float),
                "low": raw["Low"].astype(float),
                "close": raw["Close"].astype(float),
                "volume": raw["Volume"].astype("int64"),
            }
        )
        frames.append(df)

    if not frames:
        # Return an empty frame with the right shape so downstream code never
        # has to special-case "no data". This is a deliberate contract choice.
        return pd.DataFrame(columns=RAW_COLUMNS)

    return pd.concat(frames, ignore_index=True)[RAW_COLUMNS]


def write_raw_partition(df: pd.DataFrame, lake_root: str, logical_date: str) -> str:
    """
    Write a single day's raw data to a date-partitioned Parquet path.

    Layout: {lake_root}/raw/ngx_prices/dt=YYYY-MM-DD/data.parquet

    Idempotent: overwrites the partition for that date. Returns the path written.
    """
    partition_dir = Path(lake_root) / "raw" / "ngx_prices" / f"dt={logical_date}"
    partition_dir.mkdir(parents=True, exist_ok=True)
    out_path = partition_dir / "data.parquet"
    df.to_parquet(out_path, index=False)
    logger.info("Wrote %d rows to %s", len(df), out_path)
    return str(out_path)


def run_ingestion(tickers: list[str], lake_root: str, logical_date: str) -> str:
    """
    Orchestration entrypoint called by the Airflow task.

    Fetches one day of data (logical_date) and lands it. We fetch a 1-day window
    [logical_date, logical_date + 1) so each DAG run owns exactly one partition.
    """
    start = logical_date
    end = (datetime.strptime(logical_date, "%Y-%m-%d") + timedelta(days=1)).strftime("%Y-%m-%d")
    df = fetch_ngx_ohlcv(tickers, start=start, end=end)
    return write_raw_partition(df, lake_root=lake_root, logical_date=logical_date)


if __name__ == "__main__":
    # Local smoke test. Run: python -m ingestion.fetch_ngx_prices
    logging.basicConfig(level=logging.INFO)
    test_tickers = ["DANGCEM", "GTCO", "MTNN", "ZENITHBANK", "ARADEL"]
    lake = os.environ.get("LAKE_ROOT", "/tmp/ngx_lake")
    path = run_ingestion(test_tickers, lake_root=lake, logical_date="2024-01-15")
    print(f"Wrote: {path}")
