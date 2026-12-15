-- Query 22: Latest Store Inventory Stockout & Reorder Alert Report
with latest_snapshot as (
    select max(snapshot_date) as max_date
    from analytics_dw_marts.fact_inventory_snapshots
)

select
    inv.store_id,
    st.store_name,
    inv.product_id,
    p.sku,
    p.category,
    inv.snapshot_date,
    inv.quantity_on_hand,
    inv.reorder_level,
    inv.stock_valuation_amount,
    inv.is_stockout,
    inv.is_below_reorder_level
from analytics_dw_marts.fact_inventory_snapshots inv
inner join latest_snapshot ls
    on inv.snapshot_date = ls.max_date
inner join analytics_dw_marts.dim_products p
    on inv.product_id = p.product_id
inner join analytics_dw_marts.dim_stores st
    on inv.store_id = st.store_id
where inv.is_below_reorder_level
order by inv.is_stockout desc, inv.quantity_on_hand asc, inv.stock_valuation_amount desc;
