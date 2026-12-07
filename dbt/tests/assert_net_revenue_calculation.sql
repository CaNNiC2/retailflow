-- Revenue calculation accuracy: recompute every amount from its raw inputs.
-- Components must add up exactly; net revenue may differ from the unrounded formula by at
-- most one cent because gross and discount are each rounded to cents.
select transaction_id, quantity, unit_price, discount_pct, gross_amount, discount_amount,
       net_revenue, cost_amount, gross_profit
from {{ ref('fct_sales') }}
where gross_amount <> round(quantity * unit_price, 2)
   or discount_amount <> round(quantity * unit_price * discount_pct, 2)
   or net_revenue <> gross_amount - discount_amount
   or gross_profit <> net_revenue - cost_amount
   or abs(net_revenue - quantity * unit_price * (1 - discount_pct)) > 0.01
