-- One row per supplier, with sales and delivery metrics
with sales as (
    select
        supplier_key,
        count(*) as line_count,
        sum(quantity) as units_sold,
        sum(net_revenue) as net_revenue,
        sum(margin) as margin,
        sum(case when is_late then 1 else 0 end) as late_line_count,
        avg(days_to_ship) as average_days_to_ship
    from {{ ref('fct_line_items') }}
    group by supplier_key
)

select
    s.supplier_key,
    s.supplier_name,
    n.nation,
    n.region,
    s.account_balance,
    coalesce(sales.line_count, 0) as line_count,
    coalesce(sales.units_sold, 0) as units_sold,
    coalesce(sales.net_revenue, 0) as net_revenue,
    coalesce(sales.margin, 0) as margin,
    coalesce(sales.late_line_count, 0) as late_line_count,
    sales.average_days_to_ship
from {{ ref('stg_suppliers') }} as s
inner join {{ ref('int_nations') }} as n on s.nation_key = n.nation_key
left join sales on s.supplier_key = sales.supplier_key
