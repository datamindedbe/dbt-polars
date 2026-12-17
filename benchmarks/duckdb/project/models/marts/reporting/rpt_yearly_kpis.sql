-- Company KPIs per year, combining the revenue, customer and shipping reports
with revenue as (
    select
        extract(year from order_month) as year,
        sum(order_count) as order_count,
        sum(net_revenue) as net_revenue,
        sum(margin) as margin
    from {{ ref('rpt_monthly_revenue_by_region') }}
    group by 1
),

new_customers as (
    select
        extract(year from cohort_month) as year,
        sum(active_customers) as new_customers
    from {{ ref('rpt_customer_cohorts') }}
    where months_since_first_order = 0
    group by 1
),

shipping as (
    select
        ship_year as year,
        cast(sum(late_line_count) as double) / sum(line_count) as late_share
    from {{ ref('rpt_shipping_performance') }}
    group by 1
)

select
    r.year,
    r.order_count,
    r.net_revenue,
    r.margin,
    r.margin / r.net_revenue as margin_rate,
    coalesce(c.new_customers, 0) as new_customers,
    s.late_share
from revenue as r
left join new_customers as c on r.year = c.year
left join shipping as s on r.year = s.year
