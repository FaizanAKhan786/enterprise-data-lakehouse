select
    e.employee_id,
    e.store_id,
    s.store_code,
    s.store_name,
    s.country as store_country,
    s.region as store_region,
    e.first_name,
    e.last_name,
    e.full_name,
    e.role,
    e.hire_date,
    e.is_active,
    e.updated_at
from {{ ref('stg_employees') }} e
left join {{ ref('stg_stores') }} s
    on e.store_id = s.store_id
