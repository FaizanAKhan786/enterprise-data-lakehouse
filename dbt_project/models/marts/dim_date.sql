with bounds as (
    select
        coalesce(min(order_date), cast('2026-01-01' as date)) as min_date,
        coalesce(max(order_date), cast('2026-12-31' as date)) as max_date
    from {{ ref('stg_orders') }}
),

date_spine as (
    {{ generate_date_spine('(select min_date from bounds)', '(select max_date from bounds)') }}
)

select
    {{ date_to_key('date_day') }} as date_key,
    date_day,
    cast(extract(year from date_day) as integer) as year,
    cast(extract(quarter from date_day) as integer) as quarter,
    cast(extract(month from date_day) as integer) as month,
    {{ year_month('date_day') }} as year_month,
    trim(to_char(date_day, 'Month')) as month_name,
    {{ iso_day_of_week('date_day') }} as day_of_week,
    trim(to_char(date_day, 'Day')) as day_name,
    ({{ iso_day_of_week('date_day') }} in (6, 7)) as is_weekend
from date_spine
