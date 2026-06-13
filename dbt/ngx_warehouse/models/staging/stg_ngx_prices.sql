-- Staging: one clean, typed, deduplicated row per ticker per trading day.
--
-- Why this layer exists (be ready to explain): staging does light, non-opinionated
-- cleanup only. It renames, casts, and dedupes. No business logic, no joins, no
-- aggregation. Marts depend on staging so that if the raw source schema changes,
-- you fix it once here and every mart downstream keeps working.

with source as (
    select * from {{ source('raw', 'ngx_prices') }}
),

deduped as (
    -- If a retry or backfill ever double-loaded a (ticker, date), keep the last.
    select
        *,
        row_number() over (
            partition by ticker, trade_date
            order by close desc
        ) as rn
    from source
)

select
    cast(trade_date as date)        as trade_date,
    upper(trim(ticker))             as ticker,
    cast(open as float64)           as open_price,
    cast(high as float64)           as high_price,
    cast(low as float64)            as low_price,
    cast(close as float64)          as close_price,
    cast(volume as int64)           as volume
from deduped
where rn = 1
  and close is not null
  and volume >= 0
