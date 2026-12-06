-- One row per store: latest delivered version wins if the file is re-sent with changes.
with source as (
    select * from {{ source('raw', 'stores') }}
)

select
    {{ clean_id('store_id') }}                                as store_id,
    trim(store_name)                                          as store_name,
    trim(city)                                                as city,
    trim(region)                                              as region,
    {{ try_cast_text('opened_date', 'date') }}                as opened_date,
    {{ try_cast_text('store_size_sqm', 'integer') }}          as store_size_sqm,
    _loaded_at
from source
where {{ clean_id('store_id') }} is not null
qualify row_number() over (partition by {{ clean_id('store_id') }} order by _loaded_at desc) = 1
