-- Slow-Moving Overstock SKUs with High Inventory Tie-Up
with latest_stock as (
    select
        fis.product_id,
        sum(fis.quantity_on_hand) as total_on_hand,
        sum(fis.stock_valuation_amount) as total_stock_value
    from analytics_dw_marts.fact_inventory_snapshots fis
    where fis.snapshot_date = (
        select max(sub.snapshot_date)
        from analytics_dw_marts.fact_inventory_snapshots sub
    )
    group by fis.product_id
)

select
    p.product_id,
    p.sku,
    p.product_name,
    p.category,
    ls.total_on_hand,
    round(ls.total_stock_value, 2) as total_stock_value,
    p.total_units_sold,
    round(ls.total_on_hand * 1.0 / nullif(p.total_units_sold, 0), 2) as stock_to_sales_ratio
from latest_stock ls
inner join analytics_dw_marts.dim_products p
    on ls.product_id = p.product_id
where ls.total_on_hand > 0
  and (p.total_units_sold = 0 or (ls.total_on_hand * 1.0 / nullif(p.total_units_sold, 0)) > 2.0)
order by ls.total_stock_value desc;
