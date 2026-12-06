{#
  Failure drill: fail the current model on purpose when the `fault_model` var names it, e.g.
    dbt build --vars '{"fault_model": "fct_sales"}'
  Used by retailflow.scenarios to show what a failed dbt build looks like (the model errors,
  its children are skipped, the previous tables stay as they were) and how a rerun recovers.
  Does nothing unless the var is set.
#}
{% macro fault_point() %}
  {%- if execute and var('fault_model', '') == model.name -%}
    {{ exceptions.raise_compiler_error("simulated failure in " ~ model.name ~ " (fault_model var)") }}
  {%- endif -%}
{% endmacro %}
