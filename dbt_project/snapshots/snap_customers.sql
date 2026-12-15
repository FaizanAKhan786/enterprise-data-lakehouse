{% snapshot snap_customers %}

{{
    config(
        target_schema=env_var('POSTGRES_DW_SCHEMA', 'analytics_dw') ~ '_snapshots',
        unique_key='customer_id',
        strategy='timestamp',
        updated_at='updated_at',
        invalidate_hard_deletes=True
    )
}}

select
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
    updated_at
from {{ ref('stg_customers') }}

{% endsnapshot %}
