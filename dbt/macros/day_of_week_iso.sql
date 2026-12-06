{# ISO day of week: Monday = 1 ... Sunday = 7. #}
{% macro day_of_week_iso(column) -%}
    {{ return(adapter.dispatch('day_of_week_iso')(column)) }}
{%- endmacro %}

{% macro snowflake__day_of_week_iso(column) -%}
    dayofweekiso({{ column }})
{%- endmacro %}

{% macro default__day_of_week_iso(column) -%}
    isodow({{ column }})
{%- endmacro %}
