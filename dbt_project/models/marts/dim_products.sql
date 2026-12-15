with products as (
    select * from {{ ref('stg_products') }}
),

item_sales as (
    select
        oi.product_id,
        count(*) as order_line_count,
        coalesce(sum(oi.quantity), 0) as total_units_sold,
        {{ cast_numeric('coalesce(sum(oi.line_total), 0.00)', 14, 2) }} as net_sales_amount
    from {{ ref('stg_order_items') }} oi
    inner join {{ ref('stg_orders') }} o
        on oi.order_id = o.order_id
    where o.order_status != 'cancelled'
      and not o.is_deleted
    group by oi.product_id
)

select
    p.product_id,
    p.sku,
    p.product_name,
    p.category,
    p.subcategory,
    p.brand,
    p.supplier_id,
    p.unit_price,
    p.cost_price,
    p.unit_margin,
    p.margin_pct,
    p.currency,
    p.is_active,
    coalesce(s.order_line_count, 0) as order_line_count,
    coalesce(s.total_units_sold, 0) as total_units_sold,
    {{ cast_numeric('coalesce(s.net_sales_amount, 0.00)', 14, 2) }} as net_sales_amount,
    p.created_at,
    p.updated_at
from products p
left join item_sales s
    on p.product_id = s.product_id
