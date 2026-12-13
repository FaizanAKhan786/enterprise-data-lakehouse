with snap as (
    select * from {{ ref('snap_customers') }}
)

select
    {{ surrogate_key(['customer_id', 'dbt_valid_from']) }} as customer_version_sk,
    customer_id,
    email,
    first_name,
    last_name,
    full_name,
    country,
    city,
    customer_segment,
    loyalty_tier,
    signup_date,
    is_active,
    is_deleted,
    dbt_valid_from as valid_from,
    dbt_valid_to as valid_to,
    (dbt_valid_to is null) as is_current
from snap
