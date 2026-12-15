{{
    config(
        materialized='incremental',
        unique_key='order_id',
        on_schema_change='sync_all_columns'
    )
}}

with orders_fin as (
    select * from {{ ref('int_order_financials_usd') }}
    {% if is_incremental() %}
    where updated_at >= (
        select coalesce(max(updated_at), cast('1970-01-01' as timestamp))
        from {{ this }}
    )
    {% endif %}
),

items_agg as (
    select
        order_id,
        count(*) as item_count,
        coalesce(sum(quantity), 0) as total_units
    from {{ ref('stg_order_items') }}
    group by order_id
)

select
    o.order_id,
    o.customer_id,
    coalesce(o.store_id, 'STORE-UNKNOWN') as store_id,
    o.campaign_id,
    {{ date_to_key('o.order_date') }} as order_date_key,
    o.order_date,
    o.order_status,
    o.order_channel,
    o.currency,
    o.fx_rate_to_usd,
    o.shipping_country,
    coalesce(ia.item_count, 0) as item_count,
    coalesce(ia.total_units, 0) as total_units,
    o.subtotal_amount,
    o.discount_amount,
    o.tax_amount,
    o.total_amount,
    o.total_amount_usd,
    o.captured_payment_amount,
    o.refunded_payment_amount,
    o.failed_payment_attempts,
    o.refund_count,
    {{ cast_numeric("case when o.order_status != 'cancelled' then o.total_amount else 0.00 end", 12, 2) }} as net_recognized_revenue,
    o.order_timestamp,
    o.updated_at
from orders_fin o
left join items_agg ia
    on o.order_id = ia.order_id
