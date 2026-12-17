-- Delivery performance per ship mode and year
select
    extract(year from ship_date) as ship_year,
    ship_mode,
    count(*) as line_count,
    sum(case when is_late then 1 else 0 end) as late_line_count,
    avg(days_to_ship) as average_days_to_ship,
    avg({{ dbt.datediff('ship_date', 'receipt_date', 'day') }}) as average_days_in_transit
from {{ ref('fct_line_items') }}
group by 1, 2
