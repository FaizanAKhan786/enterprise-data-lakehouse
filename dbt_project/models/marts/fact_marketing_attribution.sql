with campaigns as (
    select * from {{ ref('stg_campaigns') }}
),

attributed_orders as (
    select
        campaign_id,
        count(*) as attributed_orders,
        {{ count_if_cond("order_status != 'cancelled'") }} as completed_attributed_orders,
        coalesce({{ sum_if('total_amount', "order_status != 'cancelled'") }}, 0.00) as attributed_revenue
    from {{ ref('stg_orders') }}
    where campaign_id is not null
      and not is_deleted
    group by campaign_id
)

select
    c.campaign_id,
    c.campaign_name,
    c.channel,
    c.currency,
    c.start_date,
    c.end_date,
    c.budget_amount,
    c.spend_amount,
    coalesce(ao.attributed_orders, 0) as attributed_orders,
    coalesce(ao.completed_attributed_orders, 0) as completed_attributed_orders,
    {{ cast_numeric('coalesce(ao.attributed_revenue, 0.00)', 14, 2) }} as attributed_revenue,
    case
        when c.spend_amount > 0
            then round(coalesce(ao.attributed_revenue, 0.00) / c.spend_amount, 2)
        else 0.00
    end as roas,
    c.updated_at
from campaigns c
left join attributed_orders ao
    on c.campaign_id = ao.campaign_id
