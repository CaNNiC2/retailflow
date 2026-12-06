-- Daily revenue per store. Additive measures only, so the dashboard can filter by date and
-- store and simply sum.
select
    sales.date_day,
    sales.store_id,
    stores.store_name,
    stores.region,
    count(*)                    as transactions,
    sum(sales.quantity)         as units_sold,
    sum(sales.gross_amount)     as gross_amount,
    sum(sales.discount_amount)  as discount_amount,
    sum(sales.net_revenue)      as net_revenue,
    sum(sales.cost_amount)      as cost_amount,
    sum(sales.gross_profit)     as gross_profit
from {{ ref('fct_sales') }} as sales
inner join {{ ref('dim_stores') }} as stores on sales.store_id = stores.store_id
group by 1, 2, 3, 4
