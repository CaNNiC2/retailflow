-- Customers plus one 'GUEST' member so guest-checkout sales still join to the dimension.
select
    customer_id,
    first_name,
    last_name,
    email,
    city,
    signup_date,
    loyalty_tier,
    false as is_guest
from {{ ref('stg_customers') }}

union all

select
    'GUEST'             as customer_id,
    'Guest'             as first_name,
    'Checkout'          as last_name,
    null                as email,
    'Unknown'           as city,
    null                as signup_date,
    'guest'             as loyalty_tier,
    true                as is_guest
