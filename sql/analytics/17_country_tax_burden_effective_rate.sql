-- Query 17: Country Effective Tax Rate vs Statutory Seed Tax Rate Comparison
with country_taxes as (
    select
        shipping_country,
        count(*) as order_count,
        round(sum(subtotal_amount - discount_amount), 2) as taxable_base,
        round(sum(tax_amount), 2) as collected_tax,
        round(sum(tax_amount) / nullif(sum(subtotal_amount - discount_amount), 0), 4) as effective_tax_rate
    from analytics_dw_marts.fact_orders
    where order_status != 'cancelled'
    group by shipping_country
),

country_ref as (
    select
        country_code,
        max(region) as region,
        max(standard_tax_rate) as statutory_tax_rate
    from analytics_dw_marts.dim_locations
    group by country_code
)

select
    ct.shipping_country,
    coalesce(cr.region, 'GLOBAL') as region,
    ct.order_count,
    ct.taxable_base,
    ct.collected_tax,
    ct.effective_tax_rate,
    coalesce(cr.statutory_tax_rate, 0.0000) as statutory_tax_rate,
    round(ct.effective_tax_rate - coalesce(cr.statutory_tax_rate, 0.0000), 4) as rate_variance
from country_taxes ct
left join country_ref cr
    on ct.shipping_country = cr.country_code
order by ct.collected_tax desc;
