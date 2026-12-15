-- Query 28: Employee Staffing vs Fulfilled Order Revenue Productivity
with emp_counts as (
    select
        store_id,
        count(*) as total_staff,
        sum(case when is_active then 1 else 0 end) as active_staff
    from analytics_dw_marts.dim_employees
    group by store_id
),

store_sales as (
    select
        store_id,
        count(*) as order_count,
        sum(net_recognized_revenue) as net_revenue
    from analytics_dw_marts.fact_orders
    where order_status != 'cancelled'
    group by store_id
)

select
    st.store_id,
    st.store_name,
    coalesce(ec.active_staff, 0) as active_staff,
    coalesce(ss.order_count, 0) as order_count,
    round(coalesce(ss.net_revenue, 0.00), 2) as net_revenue,
    round(coalesce(ss.net_revenue, 0.00) / nullif(ec.active_staff, 0), 2) as revenue_per_active_employee
from analytics_dw_marts.dim_stores st
left join emp_counts ec
    on st.store_id = ec.store_id
left join store_sales ss
    on st.store_id = ss.store_id
where coalesce(ec.active_staff, 0) > 0
order by revenue_per_active_employee desc;
