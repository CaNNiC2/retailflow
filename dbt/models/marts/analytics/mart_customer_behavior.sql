-- Purchasing behaviour per known customer (guests excluded). Recency is measured against the
-- latest sale in the data, not today's date, so results are reproducible.
with customer_sales as (
    select
        sales.customer_id,
        min(sales.date_day)            as first_purchase_date,
        max(sales.date_day)            as last_purchase_date,
        count(*)                       as transactions,
        sum(sales.quantity)            as units_bought,
        sum(sales.net_revenue)         as net_revenue,
        count(distinct sales.store_id) as stores_visited
    from {{ ref('fct_sales') }} as sales
    where sales.customer_id <> 'GUEST'
    group by 1
),

reference_date as (
    select max(date_day) as as_of_date from {{ ref('fct_sales') }}
)

select
    customers.customer_id,
    customers.loyalty_tier,
    customers.city,
    customer_sales.first_purchase_date,
    customer_sales.last_purchase_date,
    customer_sales.transactions,
    customer_sales.units_bought,
    customer_sales.net_revenue,
    customer_sales.stores_visited,
    round(customer_sales.net_revenue / customer_sales.transactions, 2) as avg_transaction_value,
    {{ dbt.datediff('customer_sales.last_purchase_date', 'reference_date.as_of_date', 'day') }}
                                                                        as days_since_last_purchase,
    case
        when customer_sales.transactions >= 15 then 'loyal'
        when customer_sales.transactions >= 8 then 'regular'
        else 'occasional'
    end                                                                 as frequency_segment
from customer_sales
inner join {{ ref('dim_customers') }} as customers
    on customer_sales.customer_id = customers.customer_id
cross join reference_date
