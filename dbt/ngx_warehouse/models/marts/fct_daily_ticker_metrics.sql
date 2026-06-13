-- Mart: per-ticker daily metrics analysts and dashboards actually consume.
--
-- This is where business logic lives: daily return, 7-day and 30-day moving
-- averages, and a rolling volatility measure. Materialized as a table because
-- it is read often by BI tools and the window functions are expensive to recompute.
--
-- Interview point: moving averages and returns use window functions partitioned
-- by ticker and ordered by date. The partition keeps one ticker's history from
-- bleeding into another's. This is the kind of transformation you would not want
-- to do in the BI tool, because every dashboard refresh would recompute it.

with prices as (
    select * from {{ ref('stg_ngx_prices') }}
),

with_lag as (
    select
        trade_date,
        ticker,
        close_price,
        volume,
        lag(close_price) over (
            partition by ticker order by trade_date
        ) as prev_close
    from prices
)

select
    trade_date,
    ticker,
    close_price,
    volume,
    prev_close,
    -- Daily simple return in percent.
    case
        when prev_close is null or prev_close = 0 then null
        else round((close_price - prev_close) / prev_close * 100, 4)
    end as daily_return_pct,
    -- Moving averages over the trailing window (inclusive of current row).
    round(avg(close_price) over (
        partition by ticker order by trade_date
        rows between 6 preceding and current row
    ), 4) as ma_7d,
    round(avg(close_price) over (
        partition by ticker order by trade_date
        rows between 29 preceding and current row
    ), 4) as ma_30d,
    -- Rolling 30-day volatility (stddev of close). Proxy for risk.
    round(stddev_samp(close_price) over (
        partition by ticker order by trade_date
        rows between 29 preceding and current row
    ), 4) as volatility_30d
from with_lag
