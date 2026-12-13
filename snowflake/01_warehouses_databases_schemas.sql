-- Snowflake Architecture Foundation: Warehouses, Resource Monitors, Databases, and Schemas
-- Executed by ACCOUNTADMIN / SYSADMIN during environment bootstrap.
-- Target environments: DEV, TEST, PROD (parameterized or run per environment suffix).

USE ROLE ACCOUNTADMIN;

CREATE OR REPLACE RESOURCE MONITOR LAKEHOUSE_MONTHLY_CAP
    WITH CREDIT_QUOTA = 100
    FREQUENCY = MONTHLY
    START_TIMESTAMP = IMMEDIATELY
    TRIGGERS
        ON 75 PERCENT DO NOTIFY
        ON 90 PERCENT DO SUSPEND
        ON 100 PERCENT DO SUSPEND_IMMEDIATE;

USE ROLE SYSADMIN;

CREATE DATABASE IF NOT EXISTS ENTERPRISE_LAKEHOUSE_DEV
    DATA_RETENTION_TIME_IN_DAYS = 7
    COMMENT = 'Enterprise Retail Lakehouse Development Warehouse';

CREATE DATABASE IF NOT EXISTS ENTERPRISE_LAKEHOUSE_PROD
    DATA_RETENTION_TIME_IN_DAYS = 30
    COMMENT = 'Enterprise Retail Lakehouse Production Warehouse';

-- Dedicated compute warehouses separated by workload SLA and cost profile
CREATE WAREHOUSE IF NOT EXISTS INGESTION_WH
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE
    MIN_CLUSTER_COUNT = 1
    MAX_CLUSTER_COUNT = 2
    SCALING_POLICY = 'ECONOMY'
    RESOURCE_MONITOR = LAKEHOUSE_MONTHLY_CAP
    COMMENT = 'Dedicated to batch COPY INTO and Snowpipe loads';

CREATE WAREHOUSE IF NOT EXISTS TRANSFORM_WH
    WAREHOUSE_SIZE = 'SMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE
    MIN_CLUSTER_COUNT = 1
    MAX_CLUSTER_COUNT = 3
    SCALING_POLICY = 'STANDARD'
    RESOURCE_MONITOR = LAKEHOUSE_MONTHLY_CAP
    COMMENT = 'Dedicated to dbt-snowflake transformations, Streams & Tasks, and Dynamic Tables';

CREATE WAREHOUSE IF NOT EXISTS BI_REPORTING_WH
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 120
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE
    MIN_CLUSTER_COUNT = 1
    MAX_CLUSTER_COUNT = 4
    SCALING_POLICY = 'ECONOMY'
    RESOURCE_MONITOR = LAKEHOUSE_MONTHLY_CAP
    COMMENT = 'Dedicated to Power BI DirectQuery / Import refreshes and ad-hoc analytics';

USE DATABASE ENTERPRISE_LAKEHOUSE_DEV;

CREATE SCHEMA IF NOT EXISTS RAW
    COMMENT = 'External stage landing tables from ADLS Gen2 Delta/Parquet exports';

CREATE SCHEMA IF NOT EXISTS STAGING
    COMMENT = 'Typed staging views and dbt intermediate models';

CREATE SCHEMA IF NOT EXISTS MARTS
    COMMENT = 'Conformed retail star schema (facts, SCD Type 1/2 dimensions)';

CREATE SCHEMA IF NOT EXISTS GOVERNANCE
    COMMENT = 'Row access policies, dynamic data masking policies, and audit tables';
