-- Category performance with profit margin.
with totals as (
    select
        products.category,
        count(distinct products.product_id) as products_sold,
        count(*)                   as transactions,
        sum(sales.quantity)        as units_sold,
        sum(sales.discount_amount) as discount_amount,
        sum(sales.net_revenue)     as net_revenue,
        sum(sales.cost_amount)     as cost_amount,
        sum(sales.gross_profit)    as gross_profit
    from {{ ref('fct_sales') }} as sales
    inner join {{ ref('dim_products') }} as products on sales.product_id = products.product_id
    group by 1
)

select
    *,
    round(gross_profit / nullif(net_revenue, 0), 4)            as gross_margin_pct,
    round(net_revenue / sum(net_revenue) over (), 4)           as revenue_share_pct
from totals
