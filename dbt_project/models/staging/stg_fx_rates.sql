select
    rate_id,
    upper(trim(base_currency)) as base_currency,
    upper(trim(target_currency)) as target_currency,
    {{ cast_numeric('rate', 10, 4) }} as rate,
    cast(rate_date as date) as rate_date,
    {{ cast_timestamp('fetched_at') }} as fetched_at
from {{ source('warehouse_staging', 'stg_fx_rates') }}
