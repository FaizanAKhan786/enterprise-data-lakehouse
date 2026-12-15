select
    return_id,
    order_id,
    order_item_id,
    product_id,
    customer_id,
    lower(trim(return_reason)) as return_reason,
    lower(trim(return_status)) as return_status,
    cast(quantity_returned as integer) as quantity_returned,
    {{ cast_timestamp('returned_at') }} as returned_at,
    cast(returned_at as date) as return_date,
    {{ cast_timestamp('updated_at') }} as updated_at
from {{ source('warehouse_staging', 'stg_returns') }}
