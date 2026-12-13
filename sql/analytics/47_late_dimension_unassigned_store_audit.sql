-- Query 47: Late-Arriving Dimension Audit (Orders Mapped to Unknown Store)
select
    fo.store_id,
    ds.store_name,
    count(*) as order_count,
    round(sum(fo.net_recognized_revenue), 2) as revenue_under_dimension,
    sum(case when fo.store_id = 'STORE-UNKNOWN' then 1 else 0 end) as fallback_dimension_rows
from analytics_dw_marts.fact_orders fo
left join analytics_dw_marts.dim_stores ds
    on fo.store_id = ds.store_id
group by fo.store_id, ds.store_name
order by order_count desc;
