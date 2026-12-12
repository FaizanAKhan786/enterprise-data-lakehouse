select
    customer_id,
    lower(trim(email)) as email,
    trim(first_name) as first_name,
    trim(last_name) as last_name,
    trim(first_name) || ' ' || trim(last_name) as full_name,
    upper(trim(country)) as country,
    trim(city) as city,
    lower(trim(segment)) as customer_segment,
    signup_date::date as signup_date,
    is_active,
    created_at::timestamptz as created_at,
    updated_at::timestamptz as updated_at
from {{ source('warehouse_staging', 'stg_customers') }}
