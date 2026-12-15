-- Query 42: Device Engagement Depth and Single-Event Bounce Rate
with sess as (
    select
        session_id,
        device_type,
        count(*) as events_in_session
    from analytics_dw_marts.fact_customer_activity
    group by session_id, device_type
)

select
    device_type,
    count(*) as total_sessions,
    round(avg(events_in_session), 2) as avg_events_per_session,
    sum(case when events_in_session = 1 then 1 else 0 end) as single_event_bounces,
    round(sum(case when events_in_session = 1 then 1 else 0 end) * 100.0 / nullif(count(*), 0), 2) as bounce_rate_pct
from sess
group by device_type
order by total_sessions desc;
