-- One row per order, with the customer's location
select
    o.order_key,
    o.customer_key,
    o.order_date,
    o.order_status,
    o.order_priority,
    c.market_segment,
    n.nation,
    n.region,
    count(*) as line_count,
    sum(li.quantity) as quantity,
    sum(li.net_revenue) as net_revenue,
    sum(li.gross_revenue) as gross_revenue,
    sum(li.margin) as margin,
    sum(case when li.is_late then 1 else 0 end) as late_line_count,
    max(li.receipt_date) as last_receipt_date
from {{ ref('fct_line_items') }} as li
inner join {{ ref('stg_orders') }} as o on li.order_key = o.order_key
inner join {{ ref('stg_customers') }} as c on o.customer_key = c.customer_key
inner join {{ ref('int_nations') }} as n on c.nation_key = n.nation_key
group by
    o.order_key,
    o.customer_key,
    o.order_date,
    o.order_status,
    o.order_priority,
    c.market_segment,
    n.nation,
    n.region
