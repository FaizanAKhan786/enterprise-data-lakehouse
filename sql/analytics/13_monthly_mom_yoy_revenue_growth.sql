-- Query 13: Monthly Revenue Growth (MoM %) and Cumulative Running Total
with monthly as (
    select
        d.year_month,
        count(distinct f.order_id) as order_count,
        round(sum(f.total_amount), 2) as gross_revenue,
        round(sum(f.net_recognized_revenue), 2) as net_revenue
    from analytics_dw_marts.fact_orders f
    inner join analytics_dw_marts.dim_date d
        on f.order_date_key = d.date_key
    group by d.year_month
)

select
    year_month,
    order_count,
    gross_revenue,
    net_revenue,
    lag(net_revenue) over (order by year_month) as prev_month_net_revenue,
    round(
        (net_revenue - lag(net_revenue) over (order by year_month)) * 100.0
        / nullif(lag(net_revenue) over (order by year_month), 0),
        2
    ) as mom_growth_pct,
    sum(net_revenue) over (order by year_month rows between unbounded preceding and current row) as cumulative_net_revenue
from monthly
order by year_month;
