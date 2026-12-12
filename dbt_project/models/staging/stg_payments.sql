select
    payment_id,
    order_id,
    lower(trim(payment_method)) as payment_method,
    lower(trim(payment_status)) as payment_status,
    amount::numeric(12, 2) as amount,
    upper(trim(currency)) as currency,
    transaction_ref,
    paid_at::timestamptz as paid_at,
    updated_at::timestamptz as updated_at
from {{ source('warehouse_staging', 'stg_payments') }}
