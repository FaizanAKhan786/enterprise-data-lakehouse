-- Query 27: Store Performance Percentile Ranking Within Each Region
with store_rev as (
    select
        st.store_id,
        st.store_name,
        st.region,
        coalesce(sum(f.net_recognized_revenue), 0.00) as revenue
    from analytics_dw_marts.dim_stores st
    left join analytics_dw_marts.fact_orders f
        on st.store_id = f.store_id
       and f.order_status != 'cancelled'
    where st.store_id != 'STORE-UNKNOWN'
    group by st.store_id, st.store_name, st.region
)

select
    region,
    store_id,
    store_name,
    round(revenue, 2) as revenue,
    rank() over (partition by region order by revenue desc) as regional_rank,
    round(cast(percent_rank() over (partition by region order by revenue asc) * 100.0 as numeric), 1) as regional_percentile
from store_rev
order by region, regional_rank;
