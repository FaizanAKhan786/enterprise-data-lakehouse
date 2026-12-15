-- Query 48: Data Quality Summary Across Orders & Payments Completeness
select
    count(*) as total_orders,
    sum(case when order_status != 'cancelled' and captured_payment_amount = 0 then 1 else 0 end) as unpaid_active_orders,
    sum(case when item_count = 0 then 1 else 0 end) as orders_missing_line_items,
    sum(case when store_id = 'STORE-UNKNOWN' then 1 else 0 end) as orders_missing_store,
    round(
        (count(*) - sum(case when order_status != 'cancelled' and captured_payment_amount = 0 then 1 else 0 end)) * 100.0
        / nullif(count(*), 0),
        2
    ) as payment_completeness_pct
from analytics_dw_marts.fact_orders;
