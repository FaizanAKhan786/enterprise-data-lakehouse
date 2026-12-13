with tax_ref as (
    select * from {{ ref('country_tax_rates') }}
),

observed_locations as (
    select distinct
        country as country_code,
        city
    from {{ ref('stg_customers') }}
    union
    select distinct
        country as country_code,
        city
    from {{ ref('stg_stores') }}
    union
    select
        country_code,
        'All Cities' as city
    from tax_ref
)

select
    {{ surrogate_key(['ol.country_code', 'ol.city']) }} as location_key,
    ol.country_code,
    coalesce(tr.country_name, ol.country_code) as country_name,
    ol.city,
    coalesce(tr.region, 'GLOBAL') as region,
    {{ cast_numeric('coalesce(tr.standard_tax_rate, 0.0000)', 6, 4) }} as standard_tax_rate
from observed_locations ol
left join tax_ref tr
    on ol.country_code = tr.country_code
