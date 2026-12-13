select
    order_item_id,
    order_id,
    product_id,
    cast(quantity as integer) as quantity,
    {{ cast_numeric('unit_price', 12, 2) }} as unit_price,
    {{ cast_numeric('discount_amount', 12, 2) }} as discount_amount,
    {{ cast_numeric('line_total', 12, 2) }} as line_total,
    {{ cast_timestamp('created_at') }} as created_at,
    {{ cast_timestamp('updated_at') }} as updated_at
from {{ source('warehouse_staging', 'stg_order_items') }}
