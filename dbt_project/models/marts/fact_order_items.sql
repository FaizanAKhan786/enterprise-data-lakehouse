{{
    config(
        materialized='incremental',
        unique_key='order_item_id',
        on_schema_change='sync_all_columns'
    )
}}

select
    oi.order_item_id,
    oi.order_id,
    o.customer_id,
    oi.product_id,
    {{ date_to_key('o.order_date') }} as order_date_key,
    o.order_date,
    o.order_status,
    o.shipping_country,
    oi.quantity,
    oi.unit_price,
    p.cost_price,
    oi.discount_amount,
    oi.line_total,
    {{ cast_numeric('oi.line_total - (p.cost_price * oi.quantity)', 12, 2) }} as estimated_gross_profit,
    oi.created_at,
    oi.updated_at
from {{ ref('stg_order_items') }} oi
inner join {{ ref('stg_orders') }} o
    on oi.order_id = o.order_id
left join {{ ref('stg_products') }} p
    on oi.product_id = p.product_id
where not o.is_deleted
{% if is_incremental() %}
  and oi.updated_at >= (
      select coalesce(max(updated_at), cast('1970-01-01' as timestamp))
      from {{ this }}
  )
{% endif %}
