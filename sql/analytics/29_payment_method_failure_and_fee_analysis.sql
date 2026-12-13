-- Query 29: Payment Method Failure Rates and Gateway Fee Drag
select
    pm.payment_method,
    pm.payment_group,
    count(fp.payment_id) as payment_attempts,
    sum(case when fp.payment_status = 'captured' then 1 else 0 end) as captured_count,
    sum(case when fp.payment_status = 'failed' then 1 else 0 end) as failed_count,
    round(
        sum(case when fp.payment_status = 'failed' then 1 else 0 end) * 100.0
        / nullif(count(fp.payment_id), 0),
        2
    ) as failure_rate_pct,
    round(coalesce(sum(case when fp.payment_status = 'captured' then fp.amount else 0 end), 0), 2) as captured_volume,
    round(coalesce(sum(case when fp.payment_status = 'captured' then fp.estimated_fee_amount else 0 end), 0), 2) as estimated_gateway_fees
from analytics_dw_marts.dim_payment_methods pm
left join analytics_dw_marts.fact_payments fp
    on pm.payment_method_key = fp.payment_method_key
group by pm.payment_method, pm.payment_group
order by captured_volume desc;
