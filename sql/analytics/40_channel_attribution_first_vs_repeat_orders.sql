-- Query 40: Attributed Campaign Revenue Split by Customer Acquisition vs Retention
with customer_seq as (
    select
        order_id,
        campaign_id,
        net_recognized_revenue,
        row_number() over (partition by customer_id order by order_timestamp asc) as cust_order_seq
    from analytics_dw_marts.fact_orders
    where order_status != 'cancelled'
      and campaign_id is not null
)

select
    m.campaign_id,
    m.campaign_name,
    m.channel,
    sum(case when cs.cust_order_seq = 1 then 1 else 0 end) as acquisition_orders,
    sum(case when cs.cust_order_seq > 1 then 1 else 0 end) as retention_orders,
    round(sum(case when cs.cust_order_seq = 1 then cs.net_recognized_revenue else 0 end), 2) as acquisition_revenue,
    round(sum(case when cs.cust_order_seq > 1 then cs.net_recognized_revenue else 0 end), 2) as retention_revenue
from analytics_dw_marts.fact_marketing_attribution m
left join customer_seq cs
    on m.campaign_id = cs.campaign_id
group by m.campaign_id, m.campaign_name, m.channel
order by acquisition_revenue desc;
