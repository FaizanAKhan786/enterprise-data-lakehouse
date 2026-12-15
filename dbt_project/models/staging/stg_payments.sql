select
    payment_id,
    order_id,
    lower(trim(payment_method)) as payment_method,
    lower(trim(payment_status)) as payment_status,
    {{ cast_numeric('amount', 12, 2) }} as amount,
    upper(trim(currency)) as currency,
    transaction_ref,
    {{ cast_timestamp('paid_at') }} as paid_at,
    {{ cast_timestamp('updated_at') }} as updated_at
from {{ source('warehouse_staging', 'stg_payments') }}
