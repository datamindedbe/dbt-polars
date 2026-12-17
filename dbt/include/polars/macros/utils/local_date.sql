{# Casting a timezone-aware timestamp to date yields its UTC date. Its text form starts
   with the local date, as does that of a date, naive timestamp or ISO string.
   date() parses with an explicit format: a cast to date infers the format from the
   data, which is slower and keeps Polars from pushing filters below the expression. #}
{% macro polars__local_date(expression) -%}
    date(left(cast({{ expression }} as varchar), 10), '%Y-%m-%d')
{%- endmacro %}
