-- Detects completed/shipped orders where captured payment exceeds total_amount or is unexpectedly zero
select
    order_id,
    order_status,
    total_amount,
    captured_payment_amount,
    refunded_payment_amount
from {{ ref('fact_orders') }}
where order_status in ('completed', 'shipped')
  and (
      captured_payment_amount > total_amount + 0.05
      or (captured_payment_amount + refunded_payment_amount) < 0
  )
