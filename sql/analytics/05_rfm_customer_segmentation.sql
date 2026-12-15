-- Query 05: RFM (Recency, Frequency, Monetary) Customer Segmentation
with customer_rfm as (
    select
        c.customer_id,
        c.email_masked,
        c.country,
        coalesce(max(f.order_date), c.signup_date) as last_activity_date,
        (current_date - coalesce(max(f.order_date), c.signup_date)) as recency_days,
        count(distinct f.order_id) as frequency_orders,
        coalesce(sum(f.net_recognized_revenue), 0.00) as monetary_spend
    from analytics_dw_marts.dim_customers c
    left join analytics_dw_marts.fact_orders f
        on c.customer_id = f.customer_id
       and f.order_status != 'cancelled'
    group by c.customer_id, c.email_masked, c.country, c.signup_date
),

scored as (
    select
        *,
        ntile(4) over (order by recency_days desc) as r_score,
        ntile(4) over (order by frequency_orders asc) as f_score,
        ntile(4) over (order by monetary_spend asc) as m_score
    from customer_rfm
)

select
    customer_id,
    email_masked,
    country,
    recency_days,
    frequency_orders,
    round(monetary_spend, 2) as monetary_spend,
    r_score,
    f_score,
    m_score,
    (r_score + f_score + m_score) as rfm_total_score,
    case
        when r_score >= 3 and f_score >= 3 and m_score >= 3 then 'champions'
        when r_score >= 3 and m_score >= 2 then 'loyal_potential'
        when r_score <= 2 and f_score >= 3 then 'at_risk_vip'
        else 'standard_or_dormant'
    end as rfm_segment
from scored
order by rfm_total_score desc, monetary_spend desc;
