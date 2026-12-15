-- Query 49: Sargable Date-Key Range Pruning Query (Index & Partition Friendly)
with date_bounds as (
    select
        min(date_key) as start_key,
        max(date_key) as end_key
    from analytics_dw_marts.dim_date
)

select
    fo.order_date_key,
    fo.order_channel,
    count(*) as order_count,
    round(sum(fo.net_recognized_revenue), 2) as net_revenue
from analytics_dw_marts.fact_orders fo
cross join date_bounds db
where fo.order_date_key between db.start_key and db.end_key
group by fo.order_date_key, fo.order_channel
order by fo.order_date_key desc, net_revenue desc;
