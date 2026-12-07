{# 'ARTA' / 'arta' -> 'Arta'. Portable alternative to INITCAP, which DuckDB lacks. #}
{% macro capitalize(column) -%}
    upper(left(trim({{ column }}), 1)) || lower(substr(trim({{ column }}), 2))
{%- endmacro %}
