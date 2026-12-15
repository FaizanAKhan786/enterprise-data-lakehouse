-- Query 52: Single-Pass Executive Flash KPI Summary Snapshot
select
    count(*) as total_orders,
    sum(case when order_status != 'cancelled' then 1 else 0 end) as active_orders,
    sum(case when order_status = 'cancelled' then 1 else 0 end) as cancelled_orders,
    count(distinct customer_id) as unique_ordering_customers,
    round(coalesce(sum(total_amount), 0.00), 2) as gross_order_value,
    round(coalesce(sum(net_recognized_revenue), 0.00), 2) as net_recognized_revenue,
    round(coalesce(sum(captured_payment_amount), 0.00), 2) as total_captured_payments,
    round(coalesce(sum(refunded_payment_amount), 0.00), 2) as total_refunded_amount,
    round(coalesce(avg(case when order_status != 'cancelled' then total_amount end), 0.00), 2) as avg_active_order_value,
    sum(failed_payment_attempts) as total_failed_payment_attempts
from analytics_dw_marts.fact_orders;
