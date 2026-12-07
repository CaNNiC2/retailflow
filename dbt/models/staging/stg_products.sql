-- Current version of each product (the latest effective_from), with the category mapped to a
-- single canonical spelling. Full history: stg_product_versions / dim_products_history.
select *
from {{ ref('stg_product_versions') }}
qualify row_number() over (partition by product_id order by effective_from desc) = 1
