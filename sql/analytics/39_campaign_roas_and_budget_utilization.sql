-- Query 39: Marketing Campaign ROAS, CPA, and Budget Utilization
select
    campaign_id,
    campaign_name,
    channel,
    budget_amount,
    spend_amount,
    round(spend_amount * 100.0 / nullif(budget_amount, 0), 2) as budget_utilization_pct,
    attributed_orders,
    completed_attributed_orders,
    attributed_revenue,
    roas,
    round(spend_amount / nullif(completed_attributed_orders, 0), 2) as cost_per_acquisition
from analytics_dw_marts.fact_marketing_attribution
order by roas desc, attributed_revenue desc;
