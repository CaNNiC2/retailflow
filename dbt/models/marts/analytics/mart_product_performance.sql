-- Product league table.
with totals as (
    select
        products.product_id,
        products.product_name,
        products.category,
        products.brand,
        count(*)                   as transactions,
        sum(sales.quantity)        as units_sold,
        sum(sales.net_revenue)     as net_revenue,
        sum(sales.gross_profit)    as gross_profit
    from {{ ref('fct_sales') }} as sales
    inner join {{ ref('dim_products') }} as products on sales.product_id = products.product_id
    group by 1, 2, 3, 4
)

select
    *,
    round(gross_profit / nullif(net_revenue, 0), 4)            as gross_margin_pct,
    rank() over (order by net_revenue desc)                     as revenue_rank
from totals
