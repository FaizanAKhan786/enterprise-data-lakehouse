-- Query 12: Authenticated vs Anonymous Clickstream Activity Engagement
select
    is_authenticated_user,
    device_type,
    count(distinct session_id) as unique_sessions,
    count(*) as total_events,
    round(count(*) * 1.0 / nullif(count(distinct session_id), 0), 2) as avg_events_per_session,
    sum(case when event_type = 'purchase' then 1 else 0 end) as purchase_events
from analytics_dw_marts.fact_customer_activity
group by is_authenticated_user, device_type
order by unique_sessions desc, device_type;
