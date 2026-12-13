select
    employee_id,
    store_id,
    trim(first_name) as first_name,
    trim(last_name) as last_name,
    trim(first_name) || ' ' || trim(last_name) as full_name,
    lower(trim(role)) as role,
    cast(hire_date as date) as hire_date,
    is_active,
    {{ cast_timestamp('updated_at') }} as updated_at
from {{ source('warehouse_staging', 'stg_employees') }}
