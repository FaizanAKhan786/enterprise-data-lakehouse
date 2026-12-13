-- Query 50: Warehouse Ingestion & Fact Freshness SLA Audit
select
    'fact_orders' as mart_table,
    count(*) as row_count,
    min(order_date) as min_business_date,
    max(order_date) as max_business_date,
    max(updated_at) as latest_updated_at
from analytics_dw_marts.fact_orders
union all
select
    'fact_payments',
    count(*),
    null,
    null,
    max(updated_at)
from analytics_dw_marts.fact_payments
union all
select
    'fact_shipping',
    count(*),
    null,
    null,
    max(updated_at)
from analytics_dw_marts.fact_shipping
union all
select
    'fact_inventory_snapshots',
    count(*),
    min(snapshot_date),
    max(snapshot_date),
    max(updated_at)
from analytics_dw_marts.fact_inventory_snapshots;
