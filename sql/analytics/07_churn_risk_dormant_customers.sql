-- Query 07: High-Value Churn Risk Customers Based on Order Dormancy
with ref_anchor as (
    select max(order_date) as max_dataset_date from analytics_dw_marts.fact_orders
),

cust_stats as (
    select
        c.customer_id,
        c.email_masked,
        c.country,
        c.customer_tier,
        c.lifetime_net_spend,
        c.completed_orders,
        cast(c.last_order_at as date) as last_order_date
    from analytics_dw_marts.dim_customers c
    where c.completed_orders >= 1
)

select
    cs.customer_id,
    cs.email_masked,
    cs.country,
    cs.customer_tier,
    cs.completed_orders,
    cs.lifetime_net_spend,
    cs.last_order_date,
    (ra.max_dataset_date - cs.last_order_date) as days_since_last_order
from cust_stats cs
cross join ref_anchor ra
where (ra.max_dataset_date - cs.last_order_date) >= 45
order by cs.lifetime_net_spend desc, days_since_last_order desc;
