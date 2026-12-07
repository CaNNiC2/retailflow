select
    store_id,
    store_name,
    city,
    region,
    opened_date,
    store_size_sqm
from {{ ref('stg_stores') }}
