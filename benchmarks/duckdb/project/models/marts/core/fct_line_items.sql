-- One row per line item. Incremental: later runs only add orders after the
-- latest order date that is already loaded. An order's line items all have the
-- order's date, so the merge only needs to compare rows of the same date: the
-- incremental predicate lets the merge skip the target rows of other dates.
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['order_key', 'line_number'],
    incremental_predicates=[
        'DBT_INTERNAL_DEST.order_date = DBT_INTERNAL_SOURCE.order_date'
    ],
) }}

{% if is_incremental() %}
    {#- Look up the latest loaded date first: with a literal, the filter is pushed
        down to the orders scan, while a scalar subquery filters only after
        int_line_items has been built in full. -#}
    {%- set max_order_date = run_query(
        'select max(order_date) as max_order_date from ' ~ this
    ).columns[0].values()[0] -%}
{% endif %}

select *
from {{ ref('int_line_items') }}
{% if is_incremental() %}
where order_date > cast('{{ max_order_date }}' as date)
{% endif %}
