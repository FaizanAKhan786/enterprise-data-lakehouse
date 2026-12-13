select
    s.shipment_id,
    s.order_id,
    o.customer_id,
    o.shipping_country,
    s.carrier,
    s.service_level,
    s.shipment_status,
    s.shipping_cost,
    s.shipped_at,
    s.delivered_at,
    case
        when s.shipped_at is not null and s.delivered_at is not null
            then round(cast(extract(epoch from (s.delivered_at - s.shipped_at)) / 3600.0 as numeric), 2)
        else null
    end as transit_hours,
    (s.shipment_status = 'delivered') as is_delivered,
    s.updated_at
from {{ ref('stg_shipping') }} s
inner join {{ ref('stg_orders') }} o
    on s.order_id = o.order_id
