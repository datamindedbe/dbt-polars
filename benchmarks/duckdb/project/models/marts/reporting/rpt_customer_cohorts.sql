-- Active customers and revenue per cohort (month of first order) and month since then
with orders as (
    select
        o.customer_key,
        cast({{ dbt.date_trunc('month', 'c.first_order_date') }} as date) as cohort_month,
        cast({{ dbt.date_trunc('month', 'o.order_date') }} as date) as order_month,
        o.net_revenue
    from {{ ref('fct_orders') }} as o
    inner join {{ ref('dim_customers') }} as c on o.customer_key = c.customer_key
)

select
    cohort_month,
    order_month,
    {{ dbt.datediff('cohort_month', 'order_month', 'month') }} as months_since_first_order,
    count(distinct customer_key) as active_customers,
    sum(net_revenue) as net_revenue
from orders
group by cohort_month, order_month
