-- Query 46: SCD Type 2 Point-in-Time Historical Customer Attribute Attribution
select
    fo.order_id,
    fo.order_timestamp,
    fo.customer_id,
    fo.net_recognized_revenue,
    scd.customer_segment as segment_at_order_time,
    scd.loyalty_tier as loyalty_tier_at_order_time,
    scd.valid_from,
    scd.valid_to
from analytics_dw_marts.fact_orders fo
left join analytics_dw_marts.dim_customers_scd2 scd
    on fo.customer_id = scd.customer_id
   and fo.order_timestamp >= scd.valid_from
   and (fo.order_timestamp < scd.valid_to or scd.valid_to is null)
order by fo.order_timestamp desc;
