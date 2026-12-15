-- Fails if fact_orders aggregate total diverges from active stg_orders by more than 0.01
with stg as (
    select coalesce(sum(total_amount), 0) as stg_total
    from {{ ref('stg_orders') }}
    where not is_deleted
),
fct as (
    select coalesce(sum(total_amount), 0) as fct_total
    from {{ ref('fact_orders') }}
)
select
    stg.stg_total,
    fct.fct_total
from stg
cross join fct
where abs(stg.stg_total - fct.fct_total) > 0.01
