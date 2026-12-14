# Six Power BI Report Areas Specification

All six report areas share conformed slicers (`Date Range`, `Country / Region`, `Order Channel`, `Customer Segment`) powered by `dim_date`, `dim_locations`, and `dim_customers`.

## 1. Executive KPIs (`Page 1: Executive Overview`)
- **KPI Cards:** Gross Order Value, Net Recognized Revenue, Active Orders, Average Order Value (AOV), Payment Reconciliation Variance, Cancellation Rate %.
- **Visuals:** Daily revenue trend with 7D rolling average line; Channel & Status stacked bar; Top 10 Customers drill-through table.
- **SQL Source:** `sql/analytics/52_daily_flash_executive_kpi_snapshot.sql`, `03_daily_revenue_rolling_avg.sql`.

## 2. Revenue & Channels (`Page 2: Revenue Analytics`)
- **Visuals:** Monthly MoM revenue waterfall & growth %; Order Channel (`web`, `mobile_ios`, `mobile_android`, `b2b_portal`) share donut; Discount tier vs AOV scatter/bar; FX-normalized vs local currency matrix.
- **SQL Source:** `sql/analytics/13_monthly_mom_yoy_revenue_growth.sql`, `15_discount_elasticity_aov_impact.sql`, `16_currency_fx_normalized_revenue.sql`.

## 3. Customer Retention & Cohorts (`Page 3: Customer 360 & Retention`)
- **Visuals:** Signup Cohort retention heatmap (`cohort_month` x `months_since_signup`); RFM segment distribution; New vs Returning revenue split area chart; Churn risk drill-through (`>45d dormant high LTV`).
- **SQL Source:** `sql/analytics/01_cohort_retention_and_ltv.sql`, `05_rfm_customer_segmentation.sql`, `10_new_vs_returning_revenue_mix.sql`.

## 4. Profitability & Inventory (`Page 4: Margin & Supply Chain`)
- **Visuals:** Category Pareto & Gross Margin % combo chart; Product SKU ranking matrix with drill-through to SKU details; Stockout & Below-Reorder alerts table; Supplier lead-time & reliability scorecard.
- **SQL Source:** `sql/analytics/02_category_pareto_and_margin.sql`, `14_gross_margin_by_category_subcategory.sql`, `22_inventory_stockout_risk_report.sql`.

## 5. Regional & Store Performance (`Page 5: Regional & Fulfillment`)
- **Visuals:** Country Choropleth / bar map (tax rate vs effective collection); Physical vs Online Store revenue & productivity ranking; Carrier delivery SLA & transit hours boxplot/table; Marketing Campaign ROAS & CPA scorecard.
- **SQL Source:** `sql/analytics/17_country_tax_burden_effective_rate.sql`, `26_store_channel_omnichannel_performance.sql`, `37_carrier_on_time_delivery_sla.sql`, `39_campaign_roas_and_budget_utilization.sql`.

## 6. Pipeline Health & Data Quality (`Page 6: Observability & Audit`)
- **Visuals:** Medallion batch SLA latency & throughput trend; Quarantine rejection count & reason breakdown (`invalid_currency`, `order_total_mismatch`, etc.); Gold vs Marts reconciliation delta KPI; Payment settlement lag histogram.
- **SQL Source:** `sql/analytics/36_gold_vs_marts_revenue_parity_check.sql`, `48_silver_quarantine_rejection_breakdown.sql`, `50_pipeline_run_sla_and_throughput_audit.sql`, plus `monitoring/audit_log.jsonl`.
