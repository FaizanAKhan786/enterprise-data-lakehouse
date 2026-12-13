-- Query 16: Local Currency vs FX-Normalized USD Revenue Breakdown
select
    currency,
    count(*) as order_count,
    round(sum(net_recognized_revenue), 2) as local_currency_revenue,
    round(avg(fx_rate_to_usd), 4) as avg_fx_rate_to_usd,
    round(sum(case when order_status != 'cancelled' then total_amount_usd else 0 end), 2) as normalized_usd_revenue
from analytics_dw_marts.fact_orders
group by currency
order by normalized_usd_revenue desc;
