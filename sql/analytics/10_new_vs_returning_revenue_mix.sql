-- Query 10: Monthly New vs Returning Customer Revenue Mix
with ranked_orders as (
    select
        f.order_id,
        f.customer_id,
        d.year_month,
        f.net_recognized_revenue,
        row_number() over (partition by f.customer_id order by f.order_timestamp asc) as cust_order_num
    from analytics_dw_marts.fact_orders f
    inner join analytics_dw_marts.dim_date d
        on f.order_date_key = d.date_key
    where f.order_status != 'cancelled'
)

select
    year_month,
    sum(case when cust_order_num = 1 then 1 else 0 end) as new_customer_orders,
    sum(case when cust_order_num > 1 then 1 else 0 end) as returning_customer_orders,
    round(sum(case when cust_order_num = 1 then net_recognized_revenue else 0 end), 2) as new_customer_revenue,
    round(sum(case when cust_order_num > 1 then net_recognized_revenue else 0 end), 2) as returning_customer_revenue,
    round(sum(net_recognized_revenue), 2) as total_revenue
from ranked_orders
group by year_month
order by year_month;
