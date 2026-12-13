-- Query 08: Customer SCD Type 2 Attribute History and Segment Transitions
with versioned as (
    select
        customer_id,
        customer_segment,
        loyalty_tier,
        valid_from,
        valid_to,
        is_current,
        lag(customer_segment) over (partition by customer_id order by valid_from) as previous_segment,
        lag(loyalty_tier) over (partition by customer_id order by valid_from) as previous_loyalty_tier,
        count(*) over (partition by customer_id) as version_count
    from analytics_dw_marts.dim_customers_scd2
)

select
    customer_id,
    previous_segment,
    customer_segment as current_or_new_segment,
    previous_loyalty_tier,
    loyalty_tier as current_or_new_loyalty_tier,
    valid_from,
    valid_to,
    is_current,
    version_count
from versioned
order by version_count desc, customer_id, valid_from desc;
