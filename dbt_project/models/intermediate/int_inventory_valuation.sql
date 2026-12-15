select
    i.inventory_id,
    i.snapshot_date,
    i.product_id,
    i.store_id,
    p.supplier_id,
    p.category,
    s.country as store_country,
    s.region as store_region,
    i.quantity_on_hand,
    i.reorder_level,
    i.unit_cost,
    {{ cast_numeric('i.quantity_on_hand * i.unit_cost', 14, 2) }} as stock_valuation_amount,
    (i.quantity_on_hand <= i.reorder_level) as is_below_reorder_level,
    (i.quantity_on_hand = 0) as is_stockout,
    i.updated_at
from {{ ref('stg_inventory') }} i
left join {{ ref('stg_products') }} p
    on i.product_id = p.product_id
left join {{ ref('stg_stores') }} s
    on i.store_id = s.store_id
