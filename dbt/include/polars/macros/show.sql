{% macro polars__get_limit_sql(sql, limit) -%}
  {%- set sql_header = config.get('sql_header') if model.language == 'sql' else none -%}
  {%- set frame_name = adapter.polars_register_show_frame(model.unique_id, (sql_header or '') ~ sql, model.extra_ctes) -%}
  select * from {{ frame_name }}
  {%- if limit is not none %}
  limit {{ limit }}
  {%- endif -%}
{%- endmacro %}
