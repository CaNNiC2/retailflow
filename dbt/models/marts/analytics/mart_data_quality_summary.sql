-- One row per data quality measure, for the dashboard and for reconciliation tests.
-- Invariant: raw_rows = duplicate_rows_removed + quarantined_rows + valid_rows_in_fct.
with raw_rows as (
    select count(*) as n from {{ ref('stg_sales') }}
),

deduplicated as (
    select count(*) as n from {{ ref('int_sales_deduplicated') }}
),

quarantine as (
    select dq_issue, count(*) as n from {{ ref('quarantine_sales') }} group by 1
),

valid as (
    select count(*) as n from {{ ref('fct_sales') }}
)

select 'volume' as check_group, 'raw_rows' as measure, n as record_count from raw_rows
union all
select 'duplicates', 'duplicate_rows_removed', raw_rows.n - deduplicated.n
from raw_rows cross join deduplicated
union all
select 'volume', 'unique_transactions', n from deduplicated
union all
select 'quarantine', 'quarantined_rows', coalesce(sum(n), 0) from quarantine
union all
select 'quarantine', 'quarantined_' || dq_issue, n from quarantine
union all
select 'volume', 'valid_rows_in_fct', n from valid
union all
select 'formatting', 'guest_checkouts', count(*) from {{ ref('fct_sales') }} where customer_id = 'GUEST'
union all
select 'formatting', 'unmapped_categories', count(*) from {{ ref('stg_products') }} where category = 'Unmapped'
