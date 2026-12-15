-- Query 34: Late-Arriving Payment Settlement Latency Analysis
select
    fp.payment_method,
    count(*) as settled_payments,
    round(cast(avg(extract(epoch from (fp.paid_at - fo.order_timestamp)) / 3600.0) as numeric), 2) as avg_settlement_lag_hours,
    round(cast(max(extract(epoch from (fp.paid_at - fo.order_timestamp)) / 3600.0) as numeric), 2) as max_settlement_lag_hours,
    sum(case when extract(epoch from (fp.paid_at - fo.order_timestamp)) / 3600.0 > 24 then 1 else 0 end) as late_payments_over_24h
from analytics_dw_marts.fact_payments fp
inner join analytics_dw_marts.fact_orders fo
    on fp.order_id = fo.order_id
where fp.paid_at is not null
  and fp.payment_status = 'captured'
group by fp.payment_method
order by avg_settlement_lag_hours desc;
