-- Mart: one row per trading day summarising the whole tracked market.
--
-- Aggregates the per-ticker fact into a market view: how many tickers traded,
-- average return, total volume, and how many advanced vs declined. This is the
-- table a "market overview" dashboard tile would point at.

with metrics as (
    select * from {{ ref('fct_daily_ticker_metrics') }}
)

select
    trade_date,
    count(distinct ticker)                                    as tickers_traded,
    round(avg(daily_return_pct), 4)                           as avg_daily_return_pct,
    sum(volume)                                               as total_volume,
    countif(daily_return_pct > 0)                             as advancers,
    countif(daily_return_pct < 0)                             as decliners,
    countif(daily_return_pct = 0)                             as unchanged
from metrics
group by trade_date
