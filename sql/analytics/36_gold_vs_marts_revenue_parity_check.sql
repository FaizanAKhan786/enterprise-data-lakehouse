-- Query 36: Delta Gold vs dbt Marts Order Revenue Reconciliation Parity Check
with gold_totals as (
    select
        coalesce(sum(order_count), 0) as gold_order_count,
        round(coalesce(sum(total_revenue), 0.00), 2) as gold_gross_revenue
    from analytics_dw.gold_daily_orders
),

mart_totals as (
    select
        count(*) as mart_order_count,
        round(coalesce(sum(total_amount), 0.00), 2) as mart_gross_revenue
    from analytics_dw_marts.fact_orders
)

select
    g.gold_order_count,
    m.mart_order_count,
    g.gold_gross_revenue,
    m.mart_gross_revenue,
    round(g.gold_gross_revenue - m.mart_gross_revenue, 2) as revenue_delta,
    (abs(g.gold_gross_revenue - m.mart_gross_revenue) <= 0.05) as is_reconciled
from gold_totals g
cross join mart_totals m;
