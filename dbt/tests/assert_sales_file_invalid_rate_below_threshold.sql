{#
  Batch-level quality gate (severity error). If one delivered file has an unusually high share
  of invalid transactions, something is wrong upstream (a broken export, a schema change), and
  publishing it would quietly drop a large slice of revenue into quarantine. Failing here stops
  dbt build before fct_sales and the marts, so the dashboard keeps the last good numbers.

  Small files are ignored (a one-row correction or resend would otherwise be "100% invalid").
  Recovery: fix the records (python -m retailflow.quarantine) or, after review, rerun with a
  higher threshold: dbt build --vars '{"max_invalid_rate_per_file": 0.5}'.
#}
{{ config(severity='error') }}

select
    _source_file,
    count(*)                                                   as transactions,
    sum(case when is_valid then 0 else 1 end)                  as invalid,
    sum(case when is_valid then 0 else 1 end) * 1.0 / count(*) as invalid_rate
from {{ ref('int_sales_validated') }}
group by _source_file
having count(*) >= {{ var('min_rows_for_invalid_rate', 50) }}
   and sum(case when is_valid then 0 else 1 end) * 1.0 / count(*)
       > {{ var('max_invalid_rate_per_file', 0.05) }}
