-- Regional Quarterly Revenue and QoQ Growth Summary
with country_region as (
    select
        country_code,
        max(region) as region
    from analytics_dw_marts.dim_locations
    group by country_code
),

quarterly as (
    select
        coalesce(cr.region, 'GLOBAL') as region,
        d.year,
        d.quarter,
        count(*) as order_count,
        round(sum(fo.net_recognized_revenue), 2) as net_revenue
    from analytics_dw_marts.fact_orders fo
    inner join analytics_dw_marts.dim_date d
        on fo.order_date_key = d.date_key
    left join country_region cr
        on fo.shipping_country = cr.country_code
    where fo.order_status != 'cancelled'
    group by coalesce(cr.region, 'GLOBAL'), d.year, d.quarter
)

select
    region,
    year,
    quarter,
    order_count,
    net_revenue,
    lag(net_revenue) over (partition by region order by year, quarter) as prev_quarter_revenue
from quarterly
order by region, year, quarter;
