-- Sales and returns per manufacturer and brand
select
    manufacturer,
    brand,
    count(*) as part_count,
    sum(units_sold) as units_sold,
    sum(units_returned) as units_returned,
    cast(sum(units_returned) as double) / nullif(sum(units_sold), 0) as return_rate,
    sum(net_revenue) as net_revenue,
    sum(margin) as margin
from {{ ref('dim_parts') }}
group by manufacturer, brand
