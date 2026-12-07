-- SCD2 integrity: every sale points at the product version that was valid on its date.
-- Returns the sales (= failures) whose date falls outside their version's validity range.
select f.transaction_id, f.date_day, h.valid_from, h.valid_to
from {{ ref('fct_sales') }} f
join {{ ref('dim_products_history') }} h on f.product_version_key = h.product_version_key
where f.date_day < h.valid_from or f.date_day >= h.valid_to
