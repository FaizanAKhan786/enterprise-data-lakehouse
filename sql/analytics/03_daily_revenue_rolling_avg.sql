-- Daily Revenue Rolling 7-Day & 30-Day Moving Averages with Day-over-Day Growth
with daily_series as (
    select
        d.date_day,
        d.year_month,
        d.is_weekend,
        count(f.order_id) as order_count,
        coalesce(sum(f.net_recognized_revenue), 0.00)::numeric(14, 2) as daily_net_revenue
    from analytics_dw_marts.dim_date d
    left join analytics_dw_marts.fact_orders f
        on d.date_key = f.order_date_key
    group by d.date_day, d.year_month, d.is_weekend
)

select
    date_day,
    year_month,
    is_weekend,
    order_count,
    daily_net_revenue,
    round(
        avg(daily_net_revenue) over (
            order by date_day
            rows between 6 preceding and current row
        ),
        2
    ) as rolling_7d_avg_revenue,
    round(
        avg(daily_net_revenue) over (
            order by date_day
            rows between 29 preceding and current row
        ),
        2
    ) as rolling_30d_avg_revenue,
    lag(daily_net_revenue) over (order by date_day) as prev_day_revenue,
    round(
        (
            (daily_net_revenue - lag(daily_net_revenue) over (order by date_day))
            / nullif(lag(daily_net_revenue) over (order by date_day), 0)
        ) * 100.0,
        2
    ) as dod_growth_pct
from daily_series
order by date_day;
