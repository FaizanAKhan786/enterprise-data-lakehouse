-- Query 37: Carrier Transit Time & On-Time Delivery SLA Scorecard
select
    carrier,
    service_level,
    count(*) as total_shipments,
    sum(case when is_delivered then 1 else 0 end) as delivered_count,
    round(sum(case when is_delivered then 1 else 0 end) * 100.0 / nullif(count(*), 0), 2) as delivery_completion_pct,
    round(avg(transit_hours), 2) as avg_transit_hours,
    round(avg(shipping_cost), 2) as avg_shipping_cost
from analytics_dw_marts.fact_shipping
group by carrier, service_level
order by delivered_count desc, avg_transit_hours asc;
