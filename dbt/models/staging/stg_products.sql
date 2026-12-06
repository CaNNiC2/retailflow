-- One row per product with the category mapped to a single canonical spelling.
with source as (
    select * from {{ source('raw', 'products') }}
),

category_mapping as (
    select * from {{ ref('category_mapping') }}
)

select
    {{ clean_id('source.product_id') }}                       as product_id,
    trim(source.product_name)                                 as product_name,
    source.category                                           as category_raw,
    coalesce(category_mapping.category, 'Unmapped')           as category,
    trim(source.brand)                                        as brand,
    {{ safe_number('source.unit_price') }}                    as list_price,
    {{ safe_number('source.unit_cost') }}                     as unit_cost,
    source._loaded_at
from source
left join category_mapping
    on lower(trim(source.category)) = category_mapping.raw_category
where {{ clean_id('source.product_id') }} is not null
qualify row_number() over (
    partition by {{ clean_id('source.product_id') }} order by source._loaded_at desc
) = 1
