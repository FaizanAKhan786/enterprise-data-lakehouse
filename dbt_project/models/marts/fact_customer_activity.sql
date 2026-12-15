{{
    config(
        materialized='incremental',
        unique_key='event_id',
        on_schema_change='sync_all_columns'
    )
}}

select
    e.event_id,
    e.customer_id,
    e.session_id,
    e.product_id,
    {{ date_to_key('e.event_date') }} as event_date_key,
    e.event_date,
    e.event_type,
    e.device_type,
    e.page_url,
    (e.customer_id is not null) as is_authenticated_user,
    e.event_timestamp
from {{ ref('stg_events') }} e
{% if is_incremental() %}
where e.event_timestamp >= (
    select coalesce(max(event_timestamp), cast('1970-01-01' as timestamp))
    from {{ this }}
)
{% endif %}
