-- Query 26: Store & Fulfillment Center Revenue Contribution
select
    st.store_id,
    st.store_code,
    st.store_name,
    st.store_type,
    st.country,
    st.region,
    count(f.order_id) as order_count,
    round(coalesce(sum(f.net_recognized_revenue), 0.00), 2) as recognized_revenue,
    round(coalesce(avg(f.total_amount), 0.00), 2) as avg_order_value
from analytics_dw_marts.dim_stores st
left join analytics_dw_marts.fact_orders f
    on st.store_id = f.store_id
   and f.order_status != 'cancelled'
group by st.store_id, st.store_code, st.store_name, st.store_type, st.country, st.region
order by recognized_revenue desc;
