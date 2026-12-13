-- Query 31: Return Rate and Primary Return Drivers by Product Category
with sold as (
    select
        p.product_id,
        p.sku,
        p.category,
        sum(oi.quantity) as units_sold
    from analytics_dw_marts.fact_order_items oi
    inner join analytics_dw_marts.dim_products p
        on oi.product_id = p.product_id
    where oi.order_status != 'cancelled'
    group by p.product_id, p.sku, p.category
),

ret as (
    select
        product_id,
        sum(quantity_returned) as units_returned,
        max(return_reason) as top_return_reason
    from analytics_dw_marts.fact_returns
    group by product_id
)

select
    s.category,
    s.sku,
    s.units_sold,
    coalesce(r.units_returned, 0) as units_returned,
    round(coalesce(r.units_returned, 0) * 100.0 / nullif(s.units_sold, 0), 2) as return_rate_pct,
    r.top_return_reason
from sold s
left join ret r
    on s.product_id = r.product_id
order by return_rate_pct desc, units_returned desc;
