{% macro run_hooks(hooks, inside_transaction=True) %}
  {% for hook in hooks | selectattr('transaction', 'equalto', inside_transaction) %}
    {% set rendered = render(hook.get('sql')) | trim %}
    {% if (rendered | length) > 0 %}
      {% if adapter.supports_sql_hooks() %}
        {% call statement(auto_begin=inside_transaction) %}
          {{ rendered }}
        {% endcall %}
      {% else %}
        {{ exceptions.raise_compiler_error(
            "dbt-polars does not support SQL hooks: SQL hooks require an Iceberg "
            ~ "catalog and Polars >= 2.2. Hooks that only call macros are supported. "
            ~ "Hook SQL:\n" ~ rendered
        ) }}
      {% endif %}
    {% endif %}
  {% endfor %}
{% endmacro %}


{% macro polars__apply_grants(relation, grant_config, should_revoke=True) %}
  {% if grant_config %}
    {{ exceptions.raise_compiler_error(
        "dbt-polars does not support grants: remove the 'grants' config from " ~ relation.render() ~ "."
    ) }}
  {% endif %}
{% endmacro %}
