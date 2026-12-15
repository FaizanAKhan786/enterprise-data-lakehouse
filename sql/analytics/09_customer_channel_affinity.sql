-- Query 09: Customer Channel Affinity and Cross-Channel Spend Comparison
with cust_channels as (
    select
        customer_id,
        count(distinct order_channel) as channels_used,
        count(*) as total_orders,
        sum(net_recognized_revenue) as total_net_revenue,
        max(case when order_channel = 'web' then 1 else 0 end) as uses_web,
        max(case when order_channel like 'mobile_%' then 1 else 0 end) as uses_mobile,
        max(case when order_channel = 'b2b_portal' then 1 else 0 end) as uses_b2b
    from analytics_dw_marts.fact_orders
    where order_status != 'cancelled'
    group by customer_id
)

select
    case when channels_used > 1 then 'omnichannel' else 'single_channel' end as channel_profile,
    count(*) as customer_count,
    sum(total_orders) as orders_count,
    round(avg(total_net_revenue), 2) as avg_customer_revenue,
    round(sum(total_net_revenue), 2) as total_segment_revenue
from cust_channels
group by case when channels_used > 1 then 'omnichannel' else 'single_channel' end
order by avg_customer_revenue desc;
