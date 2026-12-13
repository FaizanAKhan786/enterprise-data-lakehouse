-- Query 21: Frequently Co-Purchased Product Pairs (Market Basket Affinity)
select
    a.product_id as product_a,
    pa.product_name as product_a_name,
    b.product_id as product_b,
    pb.product_name as product_b_name,
    count(distinct a.order_id) as co_purchase_orders
from analytics_dw_marts.fact_order_items a
inner join analytics_dw_marts.fact_order_items b
    on a.order_id = b.order_id
   and a.product_id < b.product_id
inner join analytics_dw_marts.dim_products pa
    on a.product_id = pa.product_id
inner join analytics_dw_marts.dim_products pb
    on b.product_id = pb.product_id
group by a.product_id, pa.product_name, b.product_id, pb.product_name
order by co_purchase_orders desc, product_a, product_b
limit 20;
