select
    refund_id,
    order_id,
    payment_id,
    {{ cast_numeric('refund_amount', 12, 2) }} as refund_amount,
    upper(trim(currency)) as currency,
    lower(trim(refund_reason)) as refund_reason,
    lower(trim(refund_status)) as refund_status,
    {{ cast_timestamp('refunded_at') }} as refunded_at,
    cast(refunded_at as date) as refund_date,
    {{ cast_timestamp('updated_at') }} as updated_at
from {{ source('warehouse_staging', 'stg_refunds') }}
