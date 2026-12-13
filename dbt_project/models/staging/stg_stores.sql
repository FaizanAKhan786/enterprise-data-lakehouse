select
    store_id,
    upper(trim(store_code)) as store_code,
    trim(store_name) as store_name,
    lower(trim(store_type)) as store_type,
    upper(trim(country)) as country,
    trim(city) as city,
    upper(trim(region)) as region,
    cast(opened_date as date) as opened_date,
    is_active,
    {{ cast_timestamp('updated_at') }} as updated_at
from {{ source('warehouse_staging', 'stg_stores') }}
