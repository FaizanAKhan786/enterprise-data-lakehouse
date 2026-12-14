-- Query 51: High-Value Customer Outlier Detection (Z-Score > 1.5 Within Country)
with country_stats as (
    select
        country,
        avg(lifetime_net_spend) as avg_spend,
        stddev_pop(lifetime_net_spend) as std_spend
    from analytics_dw_marts.dim_customers
    group by country
)

select
    c.customer_id,
    c.email_masked,
    c.country,
    c.lifetime_net_spend,
    round(cast(cs.avg_spend as numeric), 2) as country_avg_spend,
    round(cast((c.lifetime_net_spend - cs.avg_spend) / nullif(cs.std_spend, 0) as numeric), 2) as spend_z_score
from analytics_dw_marts.dim_customers c
inner join country_stats cs
    on c.country = cs.country
where cs.std_spend > 0
  and (c.lifetime_net_spend - cs.avg_spend) / cs.std_spend >= 1.5
order by spend_z_score desc;
