-- Product versions with validity ranges, for joining a sale to the price, cost and category
-- in effect when it happened (SCD type 2). valid_to is exclusive. The first version of each
-- product is stretched back to 1900-01-01 so every sale of a known product finds a version.
with versions as (
    select
        *,
        row_number() over (partition by product_id order by effective_from) as version_number,
        lead(effective_from) over (partition by product_id order by effective_from) as next_from
    from {{ ref('stg_product_versions') }}
)

select
    {{ surrogate_key(['product_id', 'effective_from']) }} as product_version_key,
    product_id,
    version_number,
    product_name,
    category,
    brand,
    list_price,
    unit_cost,
    effective_from,
    case when version_number = 1 then cast('1900-01-01' as date) else effective_from end
                                                                    as valid_from,
    coalesce(next_from, cast('9999-12-31' as date))                 as valid_to,
    next_from is null                                               as is_current
from versions
