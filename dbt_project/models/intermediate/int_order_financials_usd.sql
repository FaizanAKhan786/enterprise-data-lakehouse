with orders as (
    select * from {{ ref('stg_orders') }} where not is_deleted
),

fx as (
    select
        target_currency,
        rate_date,
        rate,
        row_number() over (partition by target_currency order by rate_date desc, fetched_at desc) as rn
    from {{ ref('stg_fx_rates') }}
    where base_currency = 'USD'
),

latest_fx as (
    select target_currency, rate from fx where rn = 1
),

payments_agg as (
    select
        order_id,
        coalesce({{ sum_if('amount', "payment_status = 'captured'") }}, 0.00) as captured_payment_amount,
        coalesce({{ sum_if('amount', "payment_status = 'refunded'") }}, 0.00) as payment_refunded_amount,
        {{ count_if_cond("payment_status = 'failed'") }} as failed_payment_attempts
    from {{ ref('stg_payments') }}
    group by order_id
),

refunds_agg as (
    select
        order_id,
        coalesce({{ sum_if('refund_amount', "refund_status = 'completed'") }}, 0.00) as processed_refund_amount,
        count(*) as refund_count
    from {{ ref('stg_refunds') }}
    group by order_id
)

select
    o.order_id,
    o.customer_id,
    o.store_id,
    o.campaign_id,
    o.order_date,
    o.order_status,
    o.order_channel,
    o.currency,
    o.shipping_country,
    coalesce(fx.rate, 1.0000) as fx_rate_to_usd,
    o.subtotal_amount,
    o.discount_amount,
    o.tax_amount,
    o.total_amount,
    {{ cast_numeric('o.total_amount / coalesce(nullif(fx.rate, 0), 1.0000)', 12, 2) }} as total_amount_usd,
    {{ cast_numeric('coalesce(pa.captured_payment_amount, 0.00)', 12, 2) }} as captured_payment_amount,
    {{ cast_numeric('greatest(coalesce(pa.payment_refunded_amount, 0.00), coalesce(ra.processed_refund_amount, 0.00))', 12, 2) }} as refunded_payment_amount,
    coalesce(pa.failed_payment_attempts, 0) as failed_payment_attempts,
    coalesce(ra.refund_count, 0) as refund_count,
    o.order_timestamp,
    o.updated_at
from orders o
left join latest_fx fx
    on o.currency = fx.target_currency
left join payments_agg pa
    on o.order_id = pa.order_id
left join refunds_agg ra
    on o.order_id = ra.order_id
