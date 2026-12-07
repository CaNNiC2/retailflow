-- Chain-wide monthly revenue with margin and month-over-month growth.
with monthly as (
    select
        dates.month_start,
        count(*)                   as transactions,
        sum(sales.quantity)        as units_sold,
        sum(sales.net_revenue)     as net_revenue,
        sum(sales.cost_amount)     as cost_amount,
        sum(sales.gross_profit)    as gross_profit
    from {{ ref('fct_sales') }} as sales
    inner join {{ ref('dim_date') }} as dates on sales.date_day = dates.date_day
    group by 1
)

select
    month_start,
    transactions,
    units_sold,
    net_revenue,
    cost_amount,
    gross_profit,
    round(gross_profit / nullif(net_revenue, 0), 4)            as gross_margin_pct,
    round(net_revenue / nullif(transactions, 0), 2)            as avg_transaction_value,
    round(
        (net_revenue - lag(net_revenue) over (order by month_start))
        / nullif(lag(net_revenue) over (order by month_start), 0), 4
    )                                                           as revenue_growth_mom_pct
from monthly
