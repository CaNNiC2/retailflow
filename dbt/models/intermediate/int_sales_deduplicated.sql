-- One row per transaction_id. The source system sometimes re-sends a transaction; the most
-- recently loaded copy wins (ties broken by file and row so the result is deterministic).
with ranked as (
    select
        *,
        row_number() over (
            partition by transaction_id
            order by _loaded_at desc, _source_file desc, _source_row desc
        ) as copy_rank,
        count(*) over (partition by transaction_id) as copies_received
    from {{ ref('stg_sales') }}
)

select * exclude (copy_rank)
from ranked
where copy_rank = 1
