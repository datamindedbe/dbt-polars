-- Suppliers ranked by units sold within their region
select
    region,
    supplier_key,
    supplier_name,
    nation,
    units_sold,
    net_revenue,
    cast(late_line_count as double) / nullif(line_count, 0) as late_share,
    row_number() over (
        partition by region order by units_sold desc, supplier_key
    ) as region_rank
from {{ ref('dim_suppliers') }}
