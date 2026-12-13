-- Ensures line-item subtotals sum closely to order subtotal where line items exist
with line_agg as (
    select
        order_id,
        sum(line_total) as items_sum
    from {{ ref('fact_order_items') }}
    group by order_id
)
select
    o.order_id,
    o.subtotal_amount,
    l.items_sum
from {{ ref('fact_orders') }} o
inner join line_agg l
    on o.order_id = l.order_id
where abs(o.subtotal_amount - l.items_sum) > 1.00
