-- One row per part, with sales metrics
with sales as (
    select
        part_key,
        count(distinct supplier_key) as supplier_count,
        sum(quantity) as units_sold,
        sum(net_revenue) as net_revenue,
        sum(margin) as margin,
        sum(case when return_flag = 'R' then quantity else 0 end) as units_returned
    from {{ ref('fct_line_items') }}
    group by part_key
)

select
    p.part_key,
    p.manufacturer,
    p.brand,
    p.part_type,
    p.part_size,
    p.container,
    p.retail_price,
    coalesce(sales.supplier_count, 0) as supplier_count,
    coalesce(sales.units_sold, 0) as units_sold,
    coalesce(sales.units_returned, 0) as units_returned,
    coalesce(sales.net_revenue, 0) as net_revenue,
    coalesce(sales.margin, 0) as margin
from {{ ref('stg_parts') }} as p
left join sales on p.part_key = sales.part_key
