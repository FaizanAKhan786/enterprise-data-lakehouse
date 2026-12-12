-- Category & Brand Pareto Revenue Contribution and Margin Efficiency
with product_perf as (
    select
        category,
        brand,
        sum(total_units_sold) as units_sold,
        sum(net_sales_amount)::numeric(14, 2) as net_revenue,
        round(avg(margin_pct), 2) as avg_margin_pct
    from analytics_dw_marts.dim_products
    group by category, brand
),

ranked as (
    select
        category,
        brand,
        units_sold,
        net_revenue,
        avg_margin_pct,
        dense_rank() over (order by net_revenue desc) as revenue_rank,
        sum(net_revenue) over () as total_catalog_revenue,
        sum(net_revenue) over (
            order by net_revenue desc, brand asc
            rows between unbounded preceding and current row
        ) as cumulative_revenue
    from product_perf
)

select
    revenue_rank,
    category,
    brand,
    units_sold,
    net_revenue,
    avg_margin_pct,
    round((net_revenue / nullif(total_catalog_revenue, 0)) * 100.0, 2) as revenue_share_pct,
    round((cumulative_revenue / nullif(total_catalog_revenue, 0)) * 100.0, 2) as cumulative_pareto_pct
from ranked
order by revenue_rank, brand;
