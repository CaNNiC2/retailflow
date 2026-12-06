-- Every analytics mart must add up to the same net revenue as the fact table.
with fct as (
    select sum(net_revenue) as total from {{ ref('fct_sales') }}
),

marts as (
    select 'mart_daily_revenue' as mart, sum(net_revenue) as total from {{ ref('mart_daily_revenue') }}
    union all
    select 'mart_monthly_revenue', sum(net_revenue) from {{ ref('mart_monthly_revenue') }}
    union all
    select 'mart_store_performance', sum(net_revenue) from {{ ref('mart_store_performance') }}
    union all
    select 'mart_product_performance', sum(net_revenue) from {{ ref('mart_product_performance') }}
    union all
    select 'mart_category_performance', sum(net_revenue) from {{ ref('mart_category_performance') }}
)

select marts.mart, marts.total as mart_total, fct.total as fct_total
from marts
cross join fct
where abs(marts.total - fct.total) > 0.01
