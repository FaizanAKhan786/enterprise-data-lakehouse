with orders as (
    select * from {{ ref('stg_orders') }} where not is_deleted
)

select
    customer_id,
    count(*) as total_orders,
    {{ count_if_cond("order_status != 'cancelled'") }} as completed_orders,
    coalesce({{ sum_if('total_amount', "order_status != 'cancelled'") }}, 0.00) as lifetime_net_spend,
    min(order_timestamp) as first_order_at,
    max(order_timestamp) as last_order_at,
    min(order_date) as first_order_date,
    max(order_date) as last_order_date
from orders
group by customer_id
