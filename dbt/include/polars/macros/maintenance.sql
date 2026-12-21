{% macro compact(relation) %}
  {% if execute %}
    {% do adapter.polars_compact(relation) %}
  {% endif %}
{% endmacro %}


{% macro vacuum(relation, retention_hours=168, force=false) %}
  {% if execute %}
    {% do adapter.polars_vacuum(relation, retention_hours, force) %}
  {% endif %}
{% endmacro %}
