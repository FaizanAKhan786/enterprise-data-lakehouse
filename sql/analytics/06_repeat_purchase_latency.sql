-- Query 06: Customer Repeat Purchase Latency Using LAG Window Function
with ordered_purchases as (
    select
        customer_id,
        order_id,
        order_date,
        row_number() over (partition by customer_id order by order_timestamp asc) as purchase_seq,
        lag(order_date) over (partition by customer_id order by order_timestamp asc) as prev_order_date
    from analytics_dw_marts.fact_orders
    where order_status != 'cancelled'
)

select
    customer_id,
    count(*) as completed_orders,
    round(avg(order_date - prev_order_date), 1) as avg_days_between_orders,
    min(order_date - prev_order_date) as min_repeat_days,
    max(order_date - prev_order_date) as max_repeat_days
from ordered_purchases
where prev_order_date is not null
group by customer_id
order by completed_orders desc, avg_days_between_orders asc;
