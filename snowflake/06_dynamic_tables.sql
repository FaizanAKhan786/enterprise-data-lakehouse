-- DECLARATIVE REFRESH PATTERN: Snowflake Dynamic Tables
-- Automatically maintains incremental daily country revenue metrics with a 1-hour freshness SLA.

USE ROLE SYSADMIN;
USE DATABASE ENTERPRISE_LAKEHOUSE_DEV;
USE SCHEMA MARTS;
USE WAREHOUSE TRANSFORM_WH;

CREATE OR REPLACE DYNAMIC TABLE MARTS.DT_DAILY_COUNTRY_REVENUE
    TARGET_LAG = '1 hour'
    WAREHOUSE = TRANSFORM_WH
    REFRESH_MODE = AUTO
    INITIALIZE = ON_CREATE
    COMMENT = 'Declaratively refreshed daily country KPI table from curated orders'
AS
SELECT
    order_date,
    shipping_country,
    COUNT(*) AS total_orders,
    COUNT_IF(order_status != 'cancelled' AND NOT is_deleted) AS completed_orders,
    SUM(CASE WHEN order_status != 'cancelled' AND NOT is_deleted THEN total_amount ELSE 0 END) AS recognized_revenue,
    COUNT(DISTINCT customer_id) AS active_customers,
    MAX(updated_at) AS latest_record_updated_at
FROM STAGING.CURATED_ORDERS
GROUP BY order_date, shipping_country;
