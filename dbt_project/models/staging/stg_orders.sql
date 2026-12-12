select
    order_id,
    customer_id,
    lower(trim(order_status)) as order_status,
    lower(trim(order_channel)) as order_channel,
    upper(trim(currency)) as currency,
    subtotal_amount::numeric(12, 2) as subtotal_amount,
    discount_amount::numeric(12, 2) as discount_amount,
    tax_amount::numeric(12, 2) as tax_amount,
    total_amount::numeric(12, 2) as total_amount,
    upper(trim(shipping_country)) as shipping_country,
    order_timestamp::timestamptz as order_timestamp,
    order_date::date as order_date,
    updated_at::timestamptz as updated_at
from {{ source('warehouse_staging', 'stg_orders') }}
