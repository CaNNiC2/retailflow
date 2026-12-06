{# Normalise an identifier: trim whitespace and upper-case (' s006' -> 'S006'). #}
{% macro clean_id(column) -%}
    nullif(upper(trim({{ column }})), '')
{%- endmacro %}


{# Parse a money/number string, tolerating a leading '$'. Unparseable values become NULL. #}
{% macro safe_number(column, type='decimal(12,2)') -%}
    {{ try_cast_text("replace(trim(" ~ column ~ "), '$', '')", type) }}
{%- endmacro %}


{#
  Parse the timestamp formats the source system is known to send:
    2025-03-04 10:22:11   (canonical)
    04/03/2025 10:22      (European day-first, no seconds)
    2025-03-04T10:22:11   (ISO 8601)
  Anything else becomes NULL and the row is quarantined.
#}
{% macro parse_timestamp(column) -%}
    {{ return(adapter.dispatch('parse_timestamp')(column)) }}
{%- endmacro %}

{% macro snowflake__parse_timestamp(column) -%}
    coalesce(
        try_to_timestamp_ntz({{ column }}, 'YYYY-MM-DD HH24:MI:SS'),
        try_to_timestamp_ntz({{ column }}, 'DD/MM/YYYY HH24:MI'),
        try_to_timestamp_ntz({{ column }}, 'YYYY-MM-DD"T"HH24:MI:SS')
    )
{%- endmacro %}

{% macro default__parse_timestamp(column) -%}
    coalesce(
        try_strptime({{ column }}, '%Y-%m-%d %H:%M:%S'),
        try_strptime({{ column }}, '%d/%m/%Y %H:%M'),
        try_strptime({{ column }}, '%Y-%m-%dT%H:%M:%S')
    )
{%- endmacro %}


{#
  TRY_CAST for text input: returns NULL instead of failing on bad values like 'two'.
  Same syntax on Snowflake and DuckDB. (dbt.safe_cast falls back to a plain CAST on DuckDB.)
#}
{% macro try_cast_text(column, type) -%}
    try_cast({{ column }} as {{ type }})
{%- endmacro %}
