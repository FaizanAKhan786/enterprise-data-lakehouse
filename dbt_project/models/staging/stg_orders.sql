select
    order_id,
    customer_id,
    store_id,
    campaign_id,
    lower(trim(order_status)) as order_status,
    lower(trim(order_channel)) as order_channel,
    upper(trim(currency)) as currency,
    {{ cast_numeric('subtotal_amount', 12, 2) }} as subtotal_amount,
    {{ cast_numeric('discount_amount', 12, 2) }} as discount_amount,
    {{ cast_numeric('tax_amount', 12, 2) }} as tax_amount,
    {{ cast_numeric('total_amount', 12, 2) }} as total_amount,
    upper(trim(shipping_country)) as shipping_country,
    coalesce(is_deleted, false) as is_deleted,
    {{ cast_timestamp('order_timestamp') }} as order_timestamp,
    cast(order_date as date) as order_date,
    {{ cast_timestamp('updated_at') }} as updated_at
from {{ source('warehouse_staging', 'stg_orders') }}
