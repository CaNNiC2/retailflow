-- Every version of every product: one row per product_id and effective_from date.
-- The product master is delivered as dated versions (products.csv, then change files such as
-- products_2025_12.csv). If the same version is delivered twice, the latest load wins.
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
    cast(source.effective_from as date)                       as effective_from,
    source._loaded_at
from source
left join category_mapping
    on lower(trim(source.category)) = category_mapping.raw_category
where {{ clean_id('source.product_id') }} is not null
qualify row_number() over (
    partition by {{ clean_id('source.product_id') }}, source.effective_from
    order by source._loaded_at desc, source._source_row desc
) = 1
