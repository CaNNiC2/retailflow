-- One row per customer. Missing optional attributes are kept and labelled, not dropped.
with source as (
    select * from {{ source('raw', 'customers') }}
)

select
    {{ clean_id('customer_id') }}                             as customer_id,
    {{ capitalize('first_name') }}                            as first_name,
    {{ capitalize('last_name') }}                             as last_name,
    nullif(lower(trim(email)), '')                            as email,
    coalesce(nullif(trim(city), ''), 'Unknown')               as city,
    {{ try_cast_text('signup_date', 'date') }}                as signup_date,
    coalesce(nullif(lower(trim(loyalty_tier)), ''), 'unknown') as loyalty_tier,
    _loaded_at
from source
where {{ clean_id('customer_id') }} is not null
qualify row_number() over (partition by {{ clean_id('customer_id') }} order by _loaded_at desc) = 1
