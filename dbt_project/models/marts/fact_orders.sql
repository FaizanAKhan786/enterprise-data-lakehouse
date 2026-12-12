with orders as (
    select * from {{ ref('stg_orders') }}
),

items_agg as (
    select
        order_id,
        count(*) as item_count,
        coalesce(sum(quantity), 0) as total_units
    from {{ ref('stg_order_items') }}
    group by order_id
),

payments_agg as (
    select
        order_id,
        coalesce(sum(amount) filter (where payment_status = 'captured'), 0.00)::numeric(12, 2) as captured_payment_amount,
        coalesce(sum(amount) filter (where payment_status = 'refunded'), 0.00)::numeric(12, 2) as refunded_payment_amount,
        count(*) filter (where payment_status = 'failed') as failed_payment_attempts
    from {{ ref('stg_payments') }}
    group by order_id
)

select
    o.order_id,
    o.customer_id,
    to_char(o.order_date, 'YYYYMMDD')::integer as order_date_key,
    o.order_date,
    o.order_status,
    o.order_channel,
    o.currency,
    o.shipping_country,
    coalesce(ia.item_count, 0) as item_count,
    coalesce(ia.total_units, 0) as total_units,
    o.subtotal_amount,
    o.discount_amount,
    o.tax_amount,
    o.total_amount,
    coalesce(pa.captured_payment_amount, 0.00)::numeric(12, 2) as captured_payment_amount,
    coalesce(pa.refunded_payment_amount, 0.00)::numeric(12, 2) as refunded_payment_amount,
    coalesce(pa.failed_payment_attempts, 0) as failed_payment_attempts,
    case
        when o.order_status != 'cancelled' then o.total_amount
        else 0.00
    end::numeric(12, 2) as net_recognized_revenue,
    o.order_timestamp,
    o.updated_at
from orders o
left join items_agg ia
    on o.order_id = ia.order_id
left join payments_agg pa
    on o.order_id = pa.order_id
