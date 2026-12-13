-- Query 14: Gross Margin and Discount Drag by Product Category and Subcategory
select
    p.category,
    p.subcategory,
    count(distinct oi.order_id) as orders_count,
    sum(oi.quantity) as total_units,
    round(sum(oi.unit_price * oi.quantity), 2) as gross_list_value,
    round(sum(oi.discount_amount), 2) as total_discounts,
    round(sum(oi.line_total), 2) as net_item_sales,
    round(sum(oi.cost_price * oi.quantity), 2) as total_cogs,
    round(sum(oi.estimated_gross_profit), 2) as gross_profit,
    round(sum(oi.estimated_gross_profit) * 100.0 / nullif(sum(oi.line_total), 0), 2) as gross_margin_pct
from analytics_dw_marts.fact_order_items oi
inner join analytics_dw_marts.dim_products p
    on oi.product_id = p.product_id
where oi.order_status != 'cancelled'
group by p.category, p.subcategory
order by gross_profit desc;
