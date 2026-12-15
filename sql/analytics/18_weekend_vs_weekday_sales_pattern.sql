-- Query 18: Day-of-Week and Weekend vs Weekday Demand Pattern
select
    d.day_of_week,
    d.day_name,
    d.is_weekend,
    count(f.order_id) as order_count,
    round(coalesce(sum(f.net_recognized_revenue), 0.00), 2) as net_revenue,
    round(coalesce(avg(f.total_amount), 0.00), 2) as avg_order_value
from analytics_dw_marts.dim_date d
left join analytics_dw_marts.fact_orders f
    on d.date_key = f.order_date_key
   and f.order_status != 'cancelled'
group by d.day_of_week, d.day_name, d.is_weekend
order by d.day_of_week;
