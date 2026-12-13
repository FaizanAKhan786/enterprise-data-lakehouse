with customers as (
    select * from {{ ref('stg_customers') }}
),

order_metrics as (
    select * from {{ ref('int_customer_order_history') }}
)

select
    c.customer_id,
    c.email,
    coalesce(c.email_sha256, md5(c.email)) as email_sha256,
    coalesce(c.email_masked, '***@***') as email_masked,
    c.first_name,
    c.last_name,
    c.full_name,
    c.country,
    c.city,
    c.customer_segment,
    c.loyalty_tier,
    c.signup_date,
    c.is_active,
    c.is_deleted,
    coalesce(om.total_orders, 0) as total_orders,
    coalesce(om.completed_orders, 0) as completed_orders,
    {{ cast_numeric('coalesce(om.lifetime_net_spend, 0.00)', 14, 2) }} as lifetime_net_spend,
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
