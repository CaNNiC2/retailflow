-- Store league table.
with totals as (
    select
        stores.store_id,
        stores.store_name,
        stores.city,
        stores.region,
        stores.store_size_sqm,
        count(*)                   as transactions,
        sum(sales.quantity)        as units_sold,
        sum(sales.net_revenue)     as net_revenue,
        sum(sales.gross_profit)    as gross_profit
    from {{ ref('fct_sales') }} as sales
    inner join {{ ref('dim_stores') }} as stores on sales.store_id = stores.store_id
    group by 1, 2, 3, 4, 5
)

select
    *,
    round(gross_profit / nullif(net_revenue, 0), 4)            as gross_margin_pct,
    round(net_revenue / nullif(transactions, 0), 2)            as avg_transaction_value,
    round(net_revenue / nullif(store_size_sqm, 0), 2)          as revenue_per_sqm,
    round(net_revenue / sum(net_revenue) over (), 4)           as revenue_share_pct,
    rank() over (order by net_revenue desc)                     as revenue_rank
from totals
