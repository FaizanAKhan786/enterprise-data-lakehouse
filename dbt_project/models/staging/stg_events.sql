select
    event_id,
    customer_id,
    session_id,
    lower(trim(event_type)) as event_type,
    product_id,
    page_url,
    lower(trim(device_type)) as device_type,
    {{ cast_timestamp('event_timestamp') }} as event_timestamp,
    cast(event_timestamp as date) as event_date
from {{ source('warehouse_staging', 'stg_events') }}
