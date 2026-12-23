-- Customers and revenue per market segment, region and value tier
select
    market_segment,
    region,
    value_tier,
    count(*) as customer_count,
    sum(order_count) as order_count,
    sum(lifetime_revenue) as lifetime_revenue,
    avg(lifetime_revenue) as average_lifetime_revenue
from {{ ref('dim_customers') }}
group by market_segment, region, value_tier
