{#
  Sales fact, one row per valid transaction. Incremental:
  - only rows loaded recently are processed (filter on _loaded_at, not on the transaction
    date, so late-arriving transactions from old months are still picked up). The filter
    looks back `incremental_lookback_hours` before the latest row already in the table, so a
    row whose _loaded_at is slightly older than that maximum (clock skew, a load committed
    while dbt was running) is not skipped. Reprocessing is safe because of the unique key;
  - unique_key = transaction_id, so a re-sent transaction updates its row instead of
    being counted twice (MERGE on Snowflake, delete+insert on DuckDB);
  - post-hook: if the latest copy of a transaction is invalid (re-sent with bad data), its
    older valid row is removed, so a transaction is never both in the fact and in quarantine.
    The quarantine correction process brings it back.
#}
{{ config(
    materialized='incremental',
    unique_key='transaction_id',
    incremental_strategy=('merge' if target.type == 'snowflake' else 'delete+insert'),
    on_schema_change='fail',
    post_hook="delete from {{ this }} where transaction_id in (select transaction_id
               from {{ ref('int_sales_validated') }} where not is_valid)"
) }}
{{ fault_point() }}

with valid_sales as (
    select * from {{ ref('int_sales_validated') }}
    where is_valid
    {% if is_incremental() %}
      and _loaded_at > (
          select {{ dbt.dateadd('hour', -var('incremental_lookback_hours'), 'max(_loaded_at)') }}
          from {{ this }}
      )
    {% endif %}
),

amounts as (
    select
        transaction_id,
        transaction_ts,
        cast(transaction_ts as date)                         as date_day,
        store_id,
        coalesce(customer_id, 'GUEST')                       as customer_id,
        product_id,
        product_version_key,
        payment_method,
        quantity,
        unit_price,
        discount_pct,
        unit_cost,
        {{ money('quantity * unit_price') }}                 as gross_amount,
        {{ money('quantity * unit_price * discount_pct') }}  as discount_amount,
        {{ money('quantity * unit_cost') }}                  as cost_amount,
        copies_received > 1                                  as had_duplicates,
        _batch_id,
        _source_file,
        _loaded_at
    from valid_sales
),

-- Net revenue is derived from the rounded components so the cents always add up exactly.
net as (
    select *, gross_amount - discount_amount as net_revenue
    from amounts
)

select
    *,
    net_revenue - cost_amount as gross_profit
from net
