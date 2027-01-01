{{ config(schema='MARTS', materialized='table') }}

select
    symbol,
    trade_date,
    open_price,
    high_price,
    low_price,
    close_price,
    volume
from {{ ref('int_market_daily_prices') }}