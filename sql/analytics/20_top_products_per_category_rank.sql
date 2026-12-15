-- Query 20: Top 3 Revenue-Generating Products per Category (DENSE_RANK Partition)
with ranked_products as (
    select
        category,
        product_id,
        sku,
        product_name,
        total_units_sold,
        net_sales_amount,
        dense_rank() over (partition by category order by net_sales_amount desc, sku asc) as category_rank
    from analytics_dw_marts.dim_products
)

select
    category,
    category_rank,
    product_id,
    sku,
    product_name,
    total_units_sold,
    net_sales_amount
from ranked_products
where category_rank <= 3
order by category, category_rank;
