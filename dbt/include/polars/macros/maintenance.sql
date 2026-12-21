{% macro compact(relation) %}
  {% if execute %}
    {% if relation is string %}{% set relation = ref(relation) %}{% endif %}
    {% do adapter.polars_compact(relation) %}
  {% endif %}
{% endmacro %}


{% macro vacuum(relation, retention_hours=168, force=false) %}
  {% if execute %}
    {% if relation is string %}{% set relation = ref(relation) %}{% endif %}
    {% do adapter.polars_vacuum(relation, retention_hours, force) %}
  {% endif %}
{% endmacro %}
