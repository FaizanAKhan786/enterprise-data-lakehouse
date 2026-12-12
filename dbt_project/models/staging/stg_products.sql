select
    product_id,
    upper(trim(sku)) as sku,
    trim(product_name) as product_name,
    trim(category) as category,
    trim(subcategory) as subcategory,
    trim(brand) as brand,
    unit_price::numeric(12, 2) as unit_price,
    cost_price::numeric(12, 2) as cost_price,
    unit_margin::numeric(12, 2) as unit_margin,
    case
        when unit_price > 0 then round((unit_margin / unit_price) * 100.0, 2)
        else 0.00
    end as margin_pct,
    upper(trim(currency)) as currency,
    is_active,
    created_at::timestamptz as created_at,
    updated_at::timestamptz as updated_at
from {{ source('warehouse_staging', 'stg_products') }}
