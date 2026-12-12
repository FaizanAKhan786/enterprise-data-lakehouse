-- Customer Acquisition Cohort Retention & Lifetime Value Analysis
with customer_cohorts as (
    select
        customer_id,
        date_trunc('month', signup_date)::date as cohort_month,
        customer_segment,
        country
    from analytics_dw_marts.dim_customers
),

order_activity as (
    select
        f.customer_id,
        c.cohort_month,
        date_trunc('month', f.order_date)::date as order_month,
        (
            extract(year from age(date_trunc('month', f.order_date), c.cohort_month)) * 12
            + extract(month from age(date_trunc('month', f.order_date), c.cohort_month))
        )::integer as months_since_signup,
        f.net_recognized_revenue
    from analytics_dw_marts.fact_orders f
    inner join customer_cohorts c
        on f.customer_id = c.customer_id
    where f.order_status != 'cancelled'
)

select
    cohort_month,
    months_since_signup,
    count(distinct customer_id) as active_customers,
    count(*) as order_count,
    sum(net_recognized_revenue)::numeric(14, 2) as cohort_revenue,
    sum(sum(net_recognized_revenue)) over (
        partition by cohort_month
        order by months_since_signup
        rows between unbounded preceding and current row
    )::numeric(14, 2) as cumulative_cohort_revenue
from order_activity
group by cohort_month, months_since_signup
order by cohort_month, months_since_signup;
