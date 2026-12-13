-- Query 43: High-Intent Authenticated Sessions Without Same-Day Purchase
with cart_sessions as (
    select
        customer_id,
        session_id,
        event_date,
        count(*) as cart_events
    from analytics_dw_marts.fact_customer_activity
    where is_authenticated_user
      and event_type = 'add_to_cart'
    group by customer_id, session_id, event_date
)

select
    cs.customer_id,
    c.email_masked,
    cs.session_id,
    cs.event_date,
    cs.cart_events
from cart_sessions cs
inner join analytics_dw_marts.dim_customers c
    on cs.customer_id = c.customer_id
left join analytics_dw_marts.fact_orders fo
    on cs.customer_id = fo.customer_id
   and cs.event_date = fo.order_date
where fo.order_id is null
order by cs.event_date desc, cs.cart_events desc;
