-- Query 23: Annualized Inventory Turnover Ratio by Product Category
with cogs_by_cat as (
    select
        p.category,
        sum(oi.cost_price * oi.quantity) as total_cogs
    from analytics_dw_marts.fact_order_items oi
    inner join analytics_dw_marts.dim_products p
        on oi.product_id = p.product_id
    where oi.order_status != 'cancelled'
    group by p.category
),

avg_inv_by_cat as (
    select
        category,
        avg(daily_val) as avg_inventory_value
    from (
        select
            category,
            snapshot_date,
            sum(stock_valuation_amount) as daily_val
        from analytics_dw_marts.fact_inventory_snapshots
        group by category, snapshot_date
    ) daily
    group by category
)

select
    inv.category,
    round(coalesce(c.total_cogs, 0.00), 2) as total_cogs,
    round(inv.avg_inventory_value, 2) as avg_inventory_value,
    round(coalesce(c.total_cogs, 0.00) / nullif(inv.avg_inventory_value, 0), 2) as inventory_turnover_ratio
from avg_inv_by_cat inv
left join cogs_by_cat c
    on inv.category = c.category
order by inventory_turnover_ratio desc;
