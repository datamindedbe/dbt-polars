{# The local date of a date, timestamp or timezone-aware timestamp, built from its local
   year, month and day. This stays in temporal types, so it is much faster than going
   through text, and Polars can push filters below it. A cast to date would give the UTC
   date of a timezone-aware timestamp, and date_trunc('day') then a cast is wrong for
   zones ahead of UTC.
   The expression must be a date or timestamp: text raises an error, so cast it first,
   e.g. cast(col as date). Quoted ISO literals are typed by typed_temporal_literal. #}
{% macro polars__local_date(expression) -%}
    make_date(date_part('year', {{ expression }}), date_part('month', {{ expression }}), date_part('day', {{ expression }}))
{%- endmacro %}
