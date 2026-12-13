select
    product_id,
    upper(trim(sku)) as sku,
    trim(product_name) as product_name,
    trim(category) as category,
    trim(subcategory) as subcategory,
    trim(brand) as brand,
    supplier_id,
    {{ cast_numeric('unit_price', 12, 2) }} as unit_price,
    {{ cast_numeric('cost_price', 12, 2) }} as cost_price,
    {{ cast_numeric('unit_margin', 12, 2) }} as unit_margin,
    case
        when unit_price > 0 then round((unit_margin / unit_price) * 100.0, 2)
        else 0.00
    end as margin_pct,
    upper(trim(currency)) as currency,
    is_active,
    {{ cast_timestamp('created_at') }} as created_at,
    {{ cast_timestamp('updated_at') }} as updated_at
from {{ source('warehouse_staging', 'stg_products') }}
