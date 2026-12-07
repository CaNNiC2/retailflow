-- Nothing is silently discarded: every raw row is either a removed duplicate, a copy replaced
-- by a quarantine correction, a quarantined record or a valid fact row.
-- Returns a row (= failure) if the books do not balance.
with m as (
    select
        sum(case when measure = 'raw_rows' then record_count end)               as raw_rows,
        sum(case when measure = 'duplicate_rows_removed' then record_count end) as duplicates,
        sum(case when measure = 'rows_replaced_by_corrections' then record_count end)
                                                                                as replaced,
        sum(case when measure = 'quarantined_rows' then record_count end)       as quarantined,
        sum(case when measure = 'valid_rows_in_fct' then record_count end)      as valid
    from {{ ref('mart_data_quality_summary') }}
)

select *
from m
where raw_rows <> duplicates + replaced + quarantined + valid
