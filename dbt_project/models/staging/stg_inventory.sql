select
    inventory_id,
    product_id,
    store_id,
    cast(quantity_on_hand as integer) as quantity_on_hand,
    cast(reorder_level as integer) as reorder_level,
    {{ cast_numeric('unit_cost', 12, 2) }} as unit_cost,
    cast(snapshot_date as date) as snapshot_date,
    {{ cast_timestamp('updated_at') }} as updated_at
from {{ source('warehouse_staging', 'stg_inventory') }}
