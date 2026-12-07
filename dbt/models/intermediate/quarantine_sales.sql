-- Invalid transactions, kept with the reason and original values so they can be fixed at the
-- source and reprocessed. Nothing is silently discarded. On Snowflake, dbt grants the analyst
-- role SELECT on this one table so the dashboard can show it without access to the rest of
-- the INTERMEDIATE schema.
{{ config(
    materialized='table',
    grants=({'select': [env_var('SNOWFLAKE_ANALYST_ROLE', 'RETAILFLOW_ANALYST')]}
            if target.type == 'snowflake' else {})
) }}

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
