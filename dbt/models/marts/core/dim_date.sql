-- Calendar dimension. Built from a date spine so days without sales still exist.
with spine as (
    {{ dbt.date_spine(
        datepart="day",
        start_date="cast('" ~ var('date_spine_start') ~ "' as date)",
        end_date="cast('" ~ var('date_spine_end') ~ "' as date)"
    ) }}
)

select
    cast(date_day as date)                                  as date_day,
    extract(year from date_day)                             as year,
    extract(quarter from date_day)                          as quarter,
    extract(month from date_day)                            as month,
    cast({{ dbt.date_trunc('month', 'date_day') }} as date) as month_start,
    extract(day from date_day)                              as day_of_month,
    {{ day_of_week_iso('date_day') }}                       as day_of_week,
    {{ day_of_week_iso('date_day') }} in (6, 7)             as is_weekend
from spine
