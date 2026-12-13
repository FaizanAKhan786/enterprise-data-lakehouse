select
    inventory_id,
    {{ date_to_key('snapshot_date') }} as snapshot_date_key,
    snapshot_date,
    product_id,
    store_id,
    supplier_id,
    category,
    store_country,
    store_region,
    quantity_on_hand,
    reorder_level,
    unit_cost,
    stock_valuation_amount,
    is_below_reorder_level,
    is_stockout,
    updated_at
from {{ ref('int_inventory_valuation') }}
