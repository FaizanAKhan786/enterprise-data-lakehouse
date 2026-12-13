-- Query 45: Tie-Safe Incremental Watermark Slice Extraction Pattern
with watermark_state as (
    select coalesce(max(updated_at) - interval '1 hour', timestamp '1970-01-01 00:00:00') as lookback_watermark
    from analytics_dw_marts.fact_orders
)

select
    o.order_id,
    o.customer_id,
    o.order_status,
    o.total_amount,
    o.updated_at
from analytics_dw_marts.fact_orders o
cross join watermark_state w
where o.updated_at >= w.lookback_watermark
order by o.updated_at desc, o.order_id;
