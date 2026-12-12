-- Fails if any order has negative monetary amounts
select
    order_id,
    total_amount,
    net_recognized_revenue
from {{ ref('fact_orders') }}
where total_amount < 0
   or net_recognized_revenue < 0
