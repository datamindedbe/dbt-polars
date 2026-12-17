-- Revenue per month and region, with the region's share of the month
with monthly as (
    select
        cast({{ dbt.date_trunc('month', 'order_date') }} as date) as order_month,
        region,
        count(*) as order_count,
        count(distinct customer_key) as customer_count,
        sum(net_revenue) as net_revenue,
        sum(margin) as margin
    from {{ ref('fct_orders') }}
    group by 1, 2
)

select
    *,
    net_revenue / sum(net_revenue) over (partition by order_month) as revenue_share
from monthly
