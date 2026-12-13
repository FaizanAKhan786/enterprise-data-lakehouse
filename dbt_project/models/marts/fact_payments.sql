{{
    config(
        materialized='incremental',
        unique_key='payment_id',
        on_schema_change='sync_all_columns'
    )
}}

select
    p.payment_id,
    p.order_id,
    o.customer_id,
    pm.payment_method_key,
    p.payment_method,
    p.payment_status,
    p.currency,
    p.amount,
    {{ cast_numeric('p.amount * (coalesce(pm.standard_fee_bps, 250) / 10000.0)', 12, 2) }} as estimated_fee_amount,
    p.transaction_ref,
    {{ date_to_key('coalesce(cast(p.paid_at as date), o.order_date)') }} as payment_date_key,
    p.paid_at,
    p.updated_at
from {{ ref('stg_payments') }} p
inner join {{ ref('stg_orders') }} o
    on p.order_id = o.order_id
left join {{ ref('dim_payment_methods') }} pm
    on p.payment_method = pm.payment_method
{% if is_incremental() %}
where p.updated_at >= (
    select coalesce(max(updated_at), cast('1970-01-01' as timestamp))
    from {{ this }}
)
{% endif %}
