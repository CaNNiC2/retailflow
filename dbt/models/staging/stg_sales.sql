-- Typed and cleaned sales. Every raw row is kept (duplicates included); rows whose values
-- cannot be parsed get NULLs here and are quarantined downstream, never silently dropped.
with source as (
    select * from {{ source('raw', 'sales') }}
),

cleaned as (
    select
        nullif(trim(transaction_id), '')                         as transaction_id,
        {{ parse_timestamp('trim(transaction_ts)') }}            as transaction_ts,
        {{ clean_id('store_id') }}                               as store_id,
        {{ clean_id('customer_id') }}                            as customer_id,
        {{ clean_id('product_id') }}                             as product_id,
        {{ try_cast_text('trim(quantity)', 'integer') }}         as quantity,
        {{ safe_number('unit_price') }}                          as unit_price,
        {{ safe_number('discount_pct', 'decimal(5,4)') }}        as discount_pct,
        case replace(replace(lower(trim(payment_method)), ' ', '_'), '-', '_')
            when 'card' then 'card'
            when 'credit_card' then 'card'
            when 'debit_card' then 'card'
            when 'cash' then 'cash'
            when 'mobile_wallet' then 'mobile_wallet'
            when 'gift_card' then 'gift_card'
            else 'unknown'
        end                                                      as payment_method,
        -- original values kept for the quarantine report
        transaction_ts                                           as transaction_ts_raw,
        quantity                                                 as quantity_raw,
        unit_price                                               as unit_price_raw,
        _batch_id,
        _source_file,
        _source_row,
        _loaded_at
    from source
)

select * from cleaned
