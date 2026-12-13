-- Query 30: Delayed Refund & Return Impact Reconciliation Without Double-Counting
with order_returns as (
    select
        order_id,
        sum(quantity_returned) as total_units_returned,
        max(completed_refund_amount) as verified_refund_amount
    from analytics_dw_marts.fact_returns
    group by order_id
)

select
    f.order_id,
    f.order_date,
    f.order_status,
    f.total_amount as gross_order_amount,
    f.captured_payment_amount,
    f.refunded_payment_amount,
    coalesce(ort.total_units_returned, 0) as units_returned,
    round(greatest(f.captured_payment_amount - f.refunded_payment_amount, 0.00), 2) as net_settled_cash
from analytics_dw_marts.fact_orders f
left join order_returns ort
    on f.order_id = ort.order_id
where f.refunded_payment_amount > 0
   or ort.order_id is not null
order by f.order_date desc, f.order_id;
