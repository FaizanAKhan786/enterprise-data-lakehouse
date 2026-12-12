with customers as (
    select * from {{ ref('stg_customers') }}
),

order_metrics as (
    select
        customer_id,
        count(*) as total_orders,
        count(*) filter (where order_status != 'cancelled') as completed_orders,
        coalesce(sum(total_amount) filter (where order_status != 'cancelled'), 0.00)::numeric(14, 2) as lifetime_net_spend,
        min(order_timestamp) as first_order_at,
        max(order_timestamp) as last_order_at
    from {{ ref('stg_orders') }}
    group by customer_id
)

select
    c.customer_id,
    c.email,
    c.first_name,
    c.last_name,
    c.full_name,
    c.country,
    c.city,
    c.customer_segment,
    c.signup_date,
    c.is_active,
    coalesce(om.total_orders, 0) as total_orders,
    coalesce(om.completed_orders, 0) as completed_orders,
    coalesce(om.lifetime_net_spend, 0.00)::numeric(14, 2) as lifetime_net_spend,
    om.first_order_at,
    om.last_order_at,
    case
        when coalesce(om.lifetime_net_spend, 0) >= 1500 then 'platinum'
        when coalesce(om.lifetime_net_spend, 0) >= 750 then 'gold'
        when coalesce(om.lifetime_net_spend, 0) >= 250 then 'silver'
        else 'bronze'
    end as customer_tier,
    c.created_at,
    c.updated_at
from customers c
left join order_metrics om
    on c.customer_id = om.customer_id
