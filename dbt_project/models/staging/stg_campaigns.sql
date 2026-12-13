select
    campaign_id,
    trim(campaign_name) as campaign_name,
    lower(trim(channel)) as channel,
    {{ cast_numeric('budget_amount', 12, 2) }} as budget_amount,
    {{ cast_numeric('spend_amount', 12, 2) }} as spend_amount,
    upper(trim(currency)) as currency,
    cast(start_date as date) as start_date,
    cast(end_date as date) as end_date,
    {{ cast_timestamp('updated_at') }} as updated_at
from {{ source('warehouse_staging', 'stg_campaigns') }}
