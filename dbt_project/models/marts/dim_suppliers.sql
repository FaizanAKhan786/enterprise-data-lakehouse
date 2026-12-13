select
    supplier_id,
    supplier_code,
    supplier_name,
    country,
    lead_time_days,
    reliability_score,
    case
        when reliability_score >= 0.95 then 'preferred'
        when reliability_score >= 0.85 then 'standard'
        else 'watch'
    end as supplier_tier,
    is_active,
    updated_at
from {{ ref('stg_suppliers') }}
