-- Payment Reconciliation & Exception Audit Report
select
    f.order_id,
    c.email as customer_email,
    f.order_date,
    f.order_status,
    f.order_channel,
    f.total_amount,
    f.captured_payment_amount,
    f.refunded_payment_amount,
    f.failed_payment_attempts,
    (f.total_amount - f.captured_payment_amount)::numeric(12, 2) as uncollected_balance,
    case
        when f.order_status != 'cancelled' and f.captured_payment_amount = 0
            then 'missing_capture'
        when f.order_status = 'cancelled' and f.refunded_payment_amount < f.total_amount
            then 'incomplete_refund'
        when f.captured_payment_amount > f.total_amount
            then 'over_captured'
        else 'reconciled'
    end as reconciliation_status
from analytics_dw_marts.fact_orders f
inner join analytics_dw_marts.dim_customers c
    on f.customer_id = c.customer_id
where (f.order_status != 'cancelled' and abs(f.total_amount - f.captured_payment_amount) > 0.01)
   or (f.order_status = 'cancelled' and f.refunded_payment_amount = 0)
order by f.order_date desc, f.order_id asc;
