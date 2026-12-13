select
    shipment_id,
    order_id,
    trim(carrier) as carrier,
    lower(trim(service_level)) as service_level,
    {{ cast_numeric('shipping_cost', 12, 2) }} as shipping_cost,
    {{ cast_timestamp('shipped_at') }} as shipped_at,
    {{ cast_timestamp('delivered_at') }} as delivered_at,
    lower(trim(shipment_status)) as shipment_status,
    {{ cast_timestamp('updated_at') }} as updated_at
from {{ source('warehouse_staging', 'stg_shipping') }}
