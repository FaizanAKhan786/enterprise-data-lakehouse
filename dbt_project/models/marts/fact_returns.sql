with returns as (
    select * from {{ ref('stg_returns') }}
),

refunds as (
    select
        order_id,
        {{ sum_if('refund_amount', "refund_status = 'completed'") }} as completed_refund_amount,
        max(refund_reason) as latest_refund_reason
    from {{ ref('stg_refunds') }}
    group by order_id
)

select
    r.return_id,
    r.order_id,
    r.order_item_id,
    r.product_id,
    r.customer_id,
    {{ date_to_key('r.return_date') }} as return_date_key,
    r.return_date,
    r.return_reason,
    r.return_status,
    r.quantity_returned,
    {{ cast_numeric('coalesce(rf.completed_refund_amount, 0.00)', 12, 2) }} as completed_refund_amount,
    rf.latest_refund_reason,
    r.returned_at,
    r.updated_at
from returns r
left join refunds rf
    on r.order_id = rf.order_id
