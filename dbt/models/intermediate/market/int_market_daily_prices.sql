{{ config(schema='INTERMEDIATE') }}

select *
from {{ ref('stg_twelvedata_daily_prices') }}
qualify row_number() over (
    partition by symbol, trade_date
    order by loaded_at desc nulls last, source_file desc nulls last
) = 1