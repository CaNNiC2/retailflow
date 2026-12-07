-- Current product attributes (SCD type 1: changes overwrite history).
select
    product_id,
    product_name,
    category,
    brand,
    list_price,
    unit_cost,
    round((list_price - unit_cost) / list_price, 4) as list_margin_pct
from {{ ref('stg_products') }}
