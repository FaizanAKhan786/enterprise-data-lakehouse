-- Verifies aggregate parity between Gold Delta snapshot table in warehouse_staging and dbt fact_orders
with gold as (
    select coalesce(sum(total_revenue), 0) as gold_total
    from {{ source('warehouse_staging', 'gold_daily_orders') }}
),
fct as (
    select coalesce(sum(total_amount), 0) as fct_total
    from {{ ref('fact_orders') }}
)
select
    gold.gold_total,
    fct.fct_total
from gold
cross join fct
where abs(gold.gold_total - fct.fct_total) > 0.05
