-- Query 15: Discount Depth Buckets vs Average Order Value
with bucketed as (
    select
        order_id,
        total_amount,
        subtotal_amount,
        discount_amount,
        case
            when subtotal_amount <= 0 or discount_amount = 0 then '0_no_discount'
            when discount_amount / subtotal_amount <= 0.10 then '1_up_to_10_pct'
            when discount_amount / subtotal_amount <= 0.25 then '2_10_to_25_pct'
            else '3_over_25_pct'
        end as discount_tier
    from analytics_dw_marts.fact_orders
    where order_status != 'cancelled'
)

select
    discount_tier,
    count(*) as order_count,
    round(avg(total_amount), 2) as avg_order_value,
    round(sum(discount_amount), 2) as total_discount_given,
    round(sum(total_amount), 2) as net_revenue
from bucketed
group by discount_tier
order by discount_tier;
