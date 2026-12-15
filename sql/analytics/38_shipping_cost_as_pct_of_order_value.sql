-- Query 38: Freight Shipping Cost as Percentage of Order Value by Country
select
    fo.shipping_country,
    count(fs.shipment_id) as shipment_count,
    round(sum(fo.total_amount), 2) as order_revenue,
    round(sum(fs.shipping_cost), 2) as total_shipping_cost,
    round(sum(fs.shipping_cost) * 100.0 / nullif(sum(fo.total_amount), 0), 2) as shipping_cost_pct_of_revenue
from analytics_dw_marts.fact_shipping fs
inner join analytics_dw_marts.fact_orders fo
    on fs.order_id = fo.order_id
group by fo.shipping_country
order by shipping_cost_pct_of_revenue desc;
