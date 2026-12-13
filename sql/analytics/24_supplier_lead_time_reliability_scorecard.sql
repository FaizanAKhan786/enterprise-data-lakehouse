-- Query 24: Supplier Lead-Time, Reliability Scorecard & Revenue Footprint
select
    sup.supplier_id,
    sup.supplier_code,
    sup.supplier_name,
    sup.country,
    sup.supplier_tier,
    sup.lead_time_days,
    sup.reliability_score,
    count(distinct p.product_id) as supplied_skus,
    coalesce(sum(p.total_units_sold), 0) as total_units_sold,
    round(coalesce(sum(p.net_sales_amount), 0.00), 2) as attributed_product_sales
from analytics_dw_marts.dim_suppliers sup
left join analytics_dw_marts.dim_products p
    on sup.supplier_id = p.supplier_id
group by
    sup.supplier_id, sup.supplier_code, sup.supplier_name,
    sup.country, sup.supplier_tier, sup.lead_time_days, sup.reliability_score
order by attributed_product_sales desc, sup.reliability_score desc;
