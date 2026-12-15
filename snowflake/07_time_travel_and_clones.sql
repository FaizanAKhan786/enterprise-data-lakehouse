-- Snowflake Operations: Time Travel, Zero-Copy Cloning, and Query Profiling

USE ROLE SYSADMIN;
USE DATABASE ENTERPRISE_LAKEHOUSE_DEV;
USE WAREHOUSE BI_REPORTING_WH;

-- 1. Time Travel: Inspect table state 15 minutes ago or before a specific query ID
SELECT COUNT(*) AS historical_row_count
FROM STAGING.CURATED_ORDERS
AT (OFFSET => -900);

-- Example recovery after an accidental UPDATE/DELETE (commented safeguard)
-- CREATE OR REPLACE TABLE STAGING.CURATED_ORDERS_RESTORED AS
-- SELECT * FROM STAGING.CURATED_ORDERS BEFORE (STATEMENT => '<QUERY_ID>');

-- 2. Zero-Copy Cloning: Provision isolated QA / UAT environment in seconds with zero storage duplication
CREATE DATABASE IF NOT EXISTS ENTERPRISE_LAKEHOUSE_QA
    CLONE ENTERPRISE_LAKEHOUSE_DEV
    COMMENT = 'Zero-copy QA environment clone for pre-production dbt validation';

-- 3. Query Profiling & Cost Observability via ACCOUNT_USAGE
SELECT
    query_id,
    user_name,
    warehouse_name,
    execution_status,
    ROUND(total_elapsed_time / 1000.0, 2) AS elapsed_sec,
    bytes_scanned / POWER(1024, 3) AS gb_scanned,
    partitions_scanned,
    partitions_total,
    ROUND(partitions_scanned * 100.0 / NULLIF(partitions_total, 0), 2) AS partition_scan_pct,
    credits_used_cloud_services
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE start_time >= DATEADD('day', -7, CURRENT_TIMESTAMP())
  AND warehouse_name IN ('INGESTION_WH', 'TRANSFORM_WH', 'BI_REPORTING_WH')
ORDER BY total_elapsed_time DESC
LIMIT 25;

-- 4. Warehouse Credit Utilization Monitoring
SELECT
    warehouse_name,
    DATE_TRUNC('day', start_time) AS usage_day,
    ROUND(SUM(credits_used), 4) AS total_credits,
    ROUND(SUM(credits_used_compute), 4) AS compute_credits,
    ROUND(SUM(credits_used_cloud_services), 4) AS cloud_services_credits
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE start_time >= DATEADD('day', -30, CURRENT_TIMESTAMP())
GROUP BY warehouse_name, DATE_TRUNC('day', start_time)
ORDER BY usage_day DESC, total_credits DESC;
