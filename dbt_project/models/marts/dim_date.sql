with bounds as (
    select
        coalesce(min(order_date), date '2026-01-01') as min_date,
        coalesce(max(order_date), date '2026-12-31') as max_date
    from {{ ref('stg_orders') }}
),

date_spine as (
    select
        generate_series(min_date, max_date, interval '1 day')::date as date_day
    from bounds
)

select
    to_char(date_day, 'YYYYMMDD')::integer as date_key,
    date_day,
    extract(year from date_day)::integer as year,
    extract(quarter from date_day)::integer as quarter,
    extract(month from date_day)::integer as month,
    to_char(date_day, 'YYYY-MM') as year_month,
    trim(to_char(date_day, 'Month')) as month_name,
    extract(isodow from date_day)::integer as day_of_week,
    trim(to_char(date_day, 'Day')) as day_name,
    (extract(isodow from date_day)::integer in (6, 7)) as is_weekend
from date_spine
