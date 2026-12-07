{# Round a monetary expression to cents with a fixed decimal type (same on every warehouse). #}
{% macro money(expression) -%}
    cast(round({{ expression }}, 2) as decimal(14, 2))
{%- endmacro %}
