# Enterprise Retail Lakehouse — Business Glossary

| Term | Business Definition | Authoritative Layer & Table | Formula / Rule |
| :--- | :--- | :--- | :--- |
| **Gross Revenue** | Total billed order amount across all non-deleted orders before cancellations | `gold.revenue_summary` / `marts.fact_orders` | `SUM(total_amount)` |
| **Net Recognized Revenue** | Total billed amount excluding cancelled and soft-deleted orders | `gold.revenue_summary` / `marts.fact_orders` | `SUM(CASE WHEN order_status != 'cancelled' THEN total_amount ELSE 0 END)` |
| **Customer Lifetime Value (CLV)** | Cumulative net recognized spend by a customer since signup | `gold.customer_lifetime_value` / `marts.dim_customers` | `SUM(net_recognized_revenue)` per `customer_id` |
| **Customer Tier** | Spend-based loyalty segmentation | `marts.dim_customers` | `platinum >= 1500`, `gold >= 750`, `silver >= 250`, else `bronze` |
| **Cancellation Rate (%)** | Share of total placed orders cancelled | `gold.revenue_summary` | `(cancelled_orders / NULLIF(total_orders, 0)) * 100` |
| **Unit Margin** | Gross unit profit before order-level discounts | `silver.products` / `marts.dim_products` | `unit_price - cost_price` |
| **Refund Rate (%)** | Ratio of settled refunds to captured payment volume | `gold.refund_rates` | `(refunded_amount / NULLIF(captured_amount, 0)) * 100` |
| **Order Reconciliation Variance** | Difference between order billed total and captured payment total | `gold.payment_reconciliation` | `total_amount - captured_payment_amount` |
