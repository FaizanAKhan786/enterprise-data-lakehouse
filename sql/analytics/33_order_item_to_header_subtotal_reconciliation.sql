-- Query 33: Order Line-Item Subtotal vs Order Header Subtotal Parity Audit
with item_sums as (
    select
        order_id,
        count(*) as line_count,
        round(sum(line_total), 2) as line_items_subtotal
    from analytics_dw_marts.fact_order_items
    group by order_id
)

select
    f.order_id,
    f.subtotal_amount as header_subtotal,
    coalesce(i.line_items_subtotal, 0.00) as line_items_subtotal,
    round(f.subtotal_amount - coalesce(i.line_items_subtotal, 0.00), 2) as variance_amount
from analytics_dw_marts.fact_orders f
left join item_sums i
    on f.order_id = i.order_id
where abs(f.subtotal_amount - coalesce(i.line_items_subtotal, 0.00)) > 0.05
order by abs(f.subtotal_amount - coalesce(i.line_items_subtotal, 0.00)) desc;
