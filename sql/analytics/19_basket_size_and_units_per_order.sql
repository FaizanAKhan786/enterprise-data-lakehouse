-- Query 19: Order Basket Size Distribution and Multi-Unit Revenue Lift
select
    case
        when total_units <= 1 then '1_single_unit'
        when total_units <= 3 then '2_two_to_three_units'
        else '3_four_plus_units'
    end as basket_tier,
    count(*) as order_count,
    round(avg(item_count), 2) as avg_distinct_skus,
    round(avg(total_units), 2) as avg_units,
    round(avg(total_amount), 2) as avg_order_value,
    round(sum(net_recognized_revenue), 2) as total_revenue
from analytics_dw_marts.fact_orders
where order_status != 'cancelled'
group by 1
order by 1;
