select
    supplier_id,
    upper(trim(supplier_code)) as supplier_code,
    trim(supplier_name) as supplier_name,
    upper(trim(country)) as country,
    cast(lead_time_days as integer) as lead_time_days,
    {{ cast_numeric('reliability_score', 5, 4) }} as reliability_score,
    is_active,
    {{ cast_timestamp('updated_at') }} as updated_at
from {{ source('warehouse_staging', 'stg_suppliers') }}
