-- Applies the business rules to every deduplicated transaction and labels the FIRST rule it
-- breaks. Valid rows flow into fct_sales; the rest go to quarantine_sales with the reason.
-- Each sale is matched to the product version in effect on its date (SCD type 2), so its
-- unit_cost and category are the ones that applied then, not today's.
with sales as (
    select * from {{ ref('int_sales_deduplicated') }}
),

products as (
    select product_id, product_version_key, unit_cost, valid_from, valid_to
    from {{ ref('int_product_versions') }}
),

stores as (
    select store_id from {{ ref('stg_stores') }}
),

checked as (
    select
        sales.*,
        products.product_version_key,
        products.unit_cost,
        case
            when sales.transaction_ts is null then 'unparseable_timestamp'
            when sales.quantity is null or sales.quantity <= 0 then 'invalid_quantity'
            when sales.unit_price is null or sales.unit_price <= 0 then 'invalid_unit_price'
            when sales.discount_pct is null
                or sales.discount_pct < 0
                or sales.discount_pct >= 1 then 'invalid_discount'
            when products.product_id is null then 'unknown_product'
            when stores.store_id is null then 'unknown_store'
        end as dq_issue
    from sales
    left join products
        on sales.product_id = products.product_id
        and sales.transaction_ts >= cast(products.valid_from as timestamp)
        and sales.transaction_ts < cast(products.valid_to as timestamp)
    left join stores on sales.store_id = stores.store_id
)

select
    *,
    dq_issue is null as is_valid
from checked
