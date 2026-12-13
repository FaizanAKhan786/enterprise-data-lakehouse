-- Query 35: Staging Key Uniqueness & Deduplication Diagnostic Window Query
with ranked as (
    select
        order_id,
        updated_at,
        count(*) over (partition by order_id) as key_occurrences,
        row_number() over (partition by order_id order by updated_at desc) as recency_rank
    from analytics_dw_marts.fact_orders
)

select
    count(*) as total_rows,
    count(distinct order_id) as distinct_order_ids,
    sum(case when key_occurrences > 1 then 1 else 0 end) as duplicate_key_rows,
    sum(case when recency_rank = 1 then 1 else 0 end) as deduplicated_target_rows
from ranked;
