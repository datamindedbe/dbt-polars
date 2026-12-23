-- One row per customer, with lifetime metrics and a rank by order count within the nation
with order_stats as (
    select
        customer_key,
        count(*) as order_count,
        min(order_date) as first_order_date,
        max(order_date) as last_order_date,
        sum(net_revenue) as lifetime_revenue,
        sum(margin) as lifetime_margin
    from {{ ref('fct_orders') }}
    group by customer_key
),

customers as (
    select
        c.customer_key,
        c.customer_name,
        c.market_segment,
        n.nation,
        n.region,
        c.account_balance,
        coalesce(s.order_count, 0) as order_count,
        s.first_order_date,
        s.last_order_date,
        coalesce(s.lifetime_revenue, 0) as lifetime_revenue,
        coalesce(s.lifetime_margin, 0) as lifetime_margin
    from {{ ref('stg_customers') }} as c
    inner join {{ ref('int_nations') }} as n on c.nation_key = n.nation_key
    left join order_stats as s on c.customer_key = s.customer_key
)

select
    *,
    case
        when order_count = 0 then 'inactive'
        when lifetime_revenue >= 2000000 then 'platinum'
        when lifetime_revenue >= 1000000 then 'gold'
        when lifetime_revenue >= 250000 then 'silver'
        else 'bronze'
    end as value_tier,
    -- Rank on exact values: float sums can differ in the last digit between engines
    row_number() over (
        partition by nation order by order_count desc, customer_key
    ) as nation_rank
from customers
