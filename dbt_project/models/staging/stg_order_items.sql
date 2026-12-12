select
    order_item_id,
    order_id,
    product_id,
    quantity::integer as quantity,
    unit_price::numeric(12, 2) as unit_price,
    discount_amount::numeric(12, 2) as discount_amount,
    line_total::numeric(12, 2) as line_total,
    created_at::timestamptz as created_at,
    updated_at::timestamptz as updated_at
from {{ source('warehouse_staging', 'stg_order_items') }}
