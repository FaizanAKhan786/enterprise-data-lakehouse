-- Classification of Full vs Partial Refunds Across Orders
select
    case
        when refunded_payment_amount = 0 then 'no_refund'
        when refunded_payment_amount >= total_amount - 0.05 then 'full_refund'
        else 'partial_refund'
    end as refund_classification,
    count(*) as order_count,
    round(sum(total_amount), 2) as original_order_value,
    round(sum(refunded_payment_amount), 2) as total_refunded,
    round(sum(refunded_payment_amount) * 100.0 / nullif(sum(total_amount), 0), 2) as refund_ratio_pct
from analytics_dw_marts.fact_orders
group by
    case
        when refunded_payment_amount = 0 then 'no_refund'
        when refunded_payment_amount >= total_amount - 0.05 then 'full_refund'
        else 'partial_refund'
    end
order by order_count desc;
