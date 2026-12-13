-- Query 41: E-Commerce Clickstream Conversion Funnel by Event Stage
with session_flags as (
    select
        session_id,
        max(case when event_type in ('page_view', 'view_item') then 1 else 0 end) as had_view,
        max(case when event_type = 'add_to_cart' then 1 else 0 end) as had_cart,
        max(case when event_type in ('begin_checkout', 'checkout') then 1 else 0 end) as had_checkout,
        max(case when event_type = 'purchase' then 1 else 0 end) as had_purchase
    from analytics_dw_marts.fact_customer_activity
    group by session_id
)

select
    count(*) as total_sessions,
    sum(had_view) as view_sessions,
    sum(had_cart) as cart_sessions,
    sum(had_checkout) as checkout_sessions,
    sum(had_purchase) as purchase_sessions,
    round(sum(had_cart) * 100.0 / nullif(sum(had_view), 0), 2) as view_to_cart_pct,
    round(sum(had_purchase) * 100.0 / nullif(sum(had_view), 0), 2) as overall_session_conversion_pct
from session_flags;
