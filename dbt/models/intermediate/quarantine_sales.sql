-- Invalid transactions, kept with the reason and original values so they can be fixed at the
-- source and reprocessed. Nothing is silently discarded.
{{ config(materialized='table') }}

select
    transaction_id,
    dq_issue,
    transaction_ts_raw,
    store_id,
    product_id,
    quantity_raw,
    unit_price_raw,
    discount_pct,
    _source_file,
    _source_row,
    _batch_id,
    _loaded_at
from {{ ref('int_sales_validated') }}
where not is_valid
