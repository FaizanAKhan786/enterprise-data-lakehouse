select
    customer_id,
    lower(trim(email)) as email,
    email_sha256,
    email_masked,
    trim(first_name) as first_name,
    trim(last_name) as last_name,
    trim(first_name) || ' ' || trim(last_name) as full_name,
    upper(trim(country)) as country,
    trim(city) as city,
    lower(trim(segment)) as customer_segment,
    coalesce(lower(trim(loyalty_tier)), 'standard') as loyalty_tier,
    cast(signup_date as date) as signup_date,
    is_active,
    coalesce(is_deleted, false) as is_deleted,
    {{ cast_timestamp('created_at') }} as created_at,
    {{ cast_timestamp('updated_at') }} as updated_at
from {{ source('warehouse_staging', 'stg_customers') }}
