-- Audit view of quarantine corrections: who fixed what, why, and where the transaction stands
-- now. A correction is "published" once its transaction is in fct_sales, "pending_load" until
-- the pipeline has loaded its file, and "still_quarantined" if the corrected values were
-- rejected again (current_issue says why).
with corrections as (
    select * from {{ source('ops', 'quarantine_corrections') }}
),

loaded_files as (
    select file_name from {{ source('ops', 'ingestion_files') }} where status = 'LOADED'
),

published as (
    select transaction_id, _source_file from {{ ref('fct_sales') }}
),

quarantined as (
    select transaction_id, dq_issue, _source_file from {{ ref('quarantine_sales') }}
)

select
    c.correction_id,
    c.transaction_id,
    c.original_issue,
    c.original_source_file,
    c.correction_file,
    c.reason,
    c.corrected_by,
    c.submitted_at,
    case
        when l.file_name is null then 'pending_load'
        when p.transaction_id is not null then 'published'
        when q.transaction_id is not null then 'still_quarantined'
        else 'superseded'
    end as current_status,
    q.dq_issue as current_issue,
    -- false if a later delivery has replaced the corrected copy
    coalesce(p._source_file, q._source_file) = c.correction_file as correction_is_latest_copy
from corrections c
left join loaded_files l on l.file_name = c.correction_file
left join published p on p.transaction_id = c.transaction_id
left join quarantined q on q.transaction_id = c.transaction_id
