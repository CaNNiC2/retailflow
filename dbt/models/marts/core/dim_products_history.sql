-- Product dimension, SCD type 2: one row per product version with its validity range.
-- fct_sales.product_version_key points at the version in effect on the sale date.
-- valid_to is exclusive; the current version has valid_to = 9999-12-31 and is_current = true.
select * from {{ ref('int_product_versions') }}
