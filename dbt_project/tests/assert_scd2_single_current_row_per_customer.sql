-- Guarantees each customer_id has at most one active current row in SCD2 dimension
select
    customer_id,
    count(*) as current_row_count
from {{ ref('dim_customers_scd2') }}
where is_current
group by customer_id
having count(*) > 1
