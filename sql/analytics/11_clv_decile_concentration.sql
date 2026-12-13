-- Query 11: Customer Lifetime Value Decile Concentration Analysis
with deciles as (
    select
        customer_id,
        lifetime_net_spend,
        ntile(10) over (order by lifetime_net_spend asc) as ltv_decile
    from analytics_dw_marts.dim_customers
),

summary as (
    select
        ltv_decile,
        count(*) as customer_count,
        round(min(lifetime_net_spend), 2) as min_spend,
        round(max(lifetime_net_spend), 2) as max_spend,
        round(sum(lifetime_net_spend), 2) as decile_spend
    from deciles
    group by ltv_decile
)

select
    ltv_decile,
    customer_count,
    min_spend,
    max_spend,
    decile_spend,
    round(decile_spend * 100.0 / nullif(sum(decile_spend) over (), 0), 2) as spend_share_pct
from summary
order by ltv_decile desc;
