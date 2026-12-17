-- Line items, orders and the yearly KPIs all add up to the same revenue
with line_items as (
    select sum(net_revenue) as net_revenue from {{ ref('fct_line_items') }}
),

orders as (
    select sum(net_revenue) as net_revenue from {{ ref('fct_orders') }}
),

kpis as (
    select sum(net_revenue) as net_revenue from {{ ref('rpt_yearly_kpis') }}
)

select
    line_items.net_revenue as line_items_revenue,
    orders.net_revenue as orders_revenue,
    kpis.net_revenue as kpis_revenue
from line_items
cross join orders
cross join kpis
where abs(line_items.net_revenue - orders.net_revenue) > 1
    or abs(line_items.net_revenue - kpis.net_revenue) > 1
