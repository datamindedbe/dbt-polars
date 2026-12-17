-- Line items of loaded orders, with prices, costs and delivery metrics
select
    li.order_key,
    li.line_number,
    o.customer_key,
    o.order_date,
    li.part_key,
    li.supplier_key,
    li.quantity,
    li.extended_price,
    li.discount,
    li.tax,
    li.extended_price * (1 - li.discount) as net_revenue,
    li.extended_price * (1 - li.discount) * (1 + li.tax) as gross_revenue,
    li.quantity * ps.supply_cost as supply_cost,
    li.extended_price * (1 - li.discount) - li.quantity * ps.supply_cost as margin,
    li.return_flag,
    li.line_status,
    li.ship_mode,
    li.ship_date,
    li.commit_date,
    li.receipt_date,
    {{ dbt.datediff('o.order_date', 'li.ship_date', 'day') }} as days_to_ship,
    li.receipt_date > li.commit_date as is_late
from {{ ref('stg_line_items') }} as li
inner join {{ ref('stg_orders') }} as o on li.order_key = o.order_key
inner join {{ ref('stg_part_suppliers') }} as ps
    on li.part_key = ps.part_key and li.supplier_key = ps.supplier_key
