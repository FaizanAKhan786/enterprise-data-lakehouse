-- PRIMARY LOADING PATH: Azure ADLS Gen2 Parquet Snapshot -> Snowflake COPY INTO
-- Why Primary: Delta Lake in Azure Databricks produces active-row consistent Parquet snapshots
-- under `snowflake_export/<entity>/` (written via scripts/load_warehouse.py::export_snowflake_parquet_snapshot
-- or Databricks COPY/export job). Batch COPY INTO tracks file checksums for 64 days and guarantees
-- idempotent, cost-predictable ingestion aligned to ADF / Airflow orchestration windows.

USE ROLE ACCOUNTADMIN;

CREATE STORAGE INTEGRATION IF NOT EXISTS AZURE_ADLS_LAKEHOUSE_INT
    TYPE = EXTERNAL_STAGE
    STORAGE_PROVIDER = 'AZURE'
    ENABLED = TRUE
    AZURE_TENANT_ID = '<AZURE_TENANT_ID>'
    STORAGE_ALLOWED_LOCATIONS = (
        'azure://stlakehousedev.dfs.core.windows.net/silver/',
        'azure://stlakehousedev.dfs.core.windows.net/gold/',
        'azure://stlakehousedev.dfs.core.windows.net/snowflake-export/'
    );

GRANT USAGE ON INTEGRATION AZURE_ADLS_LAKEHOUSE_INT TO ROLE SYSADMIN;

USE ROLE SYSADMIN;
USE DATABASE ENTERPRISE_LAKEHOUSE_DEV;
USE SCHEMA RAW;
USE WAREHOUSE INGESTION_WH;

CREATE OR REPLACE FILE FORMAT FF_PARQUET_SNAPPY
    TYPE = 'PARQUET'
    COMPRESSION = 'SNAPPY'
    BINARY_AS_TEXT = FALSE
    TRIM_SPACE = TRUE;

CREATE OR REPLACE FILE FORMAT FF_JSONL_RAW
    TYPE = 'JSON'
    STRIP_OUTER_ARRAY = FALSE
    ALLOW_DUPLICATE = FALSE
    IGNORE_UTF8_ERRORS = FALSE;

CREATE OR REPLACE STAGE STG_ADLS_SNOWFLAKE_EXPORT
    URL = 'azure://stlakehousedev.dfs.core.windows.net/snowflake-export/'
    STORAGE_INTEGRATION = AZURE_ADLS_LAKEHOUSE_INT
    FILE_FORMAT = FF_PARQUET_SNAPPY
    COMMENT = 'Version-pinned active-row Parquet snapshots exported from Databricks Delta Silver/Gold';

-- Target landing tables (matching extended 15-entity + Gold schema contracts)
CREATE TABLE IF NOT EXISTS RAW.STG_CUSTOMERS (
    customer_id VARCHAR(32) NOT NULL,
    email VARCHAR(255) NOT NULL,
    email_sha256 VARCHAR(64),
    email_masked VARCHAR(255),
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    full_name VARCHAR(200),
    country VARCHAR(8),
    city VARCHAR(120),
    customer_segment VARCHAR(64),
    loyalty_tier VARCHAR(32),
    signup_date DATE,
    is_active BOOLEAN,
    is_deleted BOOLEAN,
    created_at TIMESTAMP_TZ,
    updated_at TIMESTAMP_TZ,
    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
    _source_file VARCHAR(512)
);

CREATE TABLE IF NOT EXISTS RAW.STG_ORDERS (
    order_id VARCHAR(32) NOT NULL,
    customer_id VARCHAR(32) NOT NULL,
    order_status VARCHAR(32) NOT NULL,
    order_channel VARCHAR(32) NOT NULL,
    currency VARCHAR(8) NOT NULL,
    subtotal_amount NUMBER(12, 2),
    discount_amount NUMBER(12, 2),
    tax_amount NUMBER(12, 2),
    total_amount NUMBER(12, 2),
    shipping_country VARCHAR(8),
    store_id VARCHAR(32),
    campaign_id VARCHAR(32),
    order_timestamp TIMESTAMP_TZ,
    order_date DATE,
    is_deleted BOOLEAN,
    updated_at TIMESTAMP_TZ,
    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
    _source_file VARCHAR(512)
);

CREATE TABLE IF NOT EXISTS RAW.STG_PAYMENTS (
    payment_id VARCHAR(32) NOT NULL,
    order_id VARCHAR(32) NOT NULL,
    payment_method VARCHAR(32) NOT NULL,
    payment_status VARCHAR(32) NOT NULL,
    currency VARCHAR(8) NOT NULL,
    amount NUMBER(12, 2) NOT NULL,
    transaction_fee NUMBER(12, 2),
    paid_at TIMESTAMP_TZ,
    is_deleted BOOLEAN,
    updated_at TIMESTAMP_TZ,
    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
    _source_file VARCHAR(512)
);

-- Primary idempotent batch load pattern with schema metadata capture and validation
COPY INTO RAW.STG_CUSTOMERS (
    customer_id, email, email_sha256, email_masked, first_name, last_name, full_name,
    country, city, customer_segment, loyalty_tier, signup_date, is_active, is_deleted,
    created_at, updated_at, _source_file
)
FROM (
    SELECT
        $1:customer_id::VARCHAR(32),
        $1:email::VARCHAR(255),
        $1:email_sha256::VARCHAR(64),
        $1:email_masked::VARCHAR(255),
        $1:first_name::VARCHAR(100),
        $1:last_name::VARCHAR(100),
        $1:full_name::VARCHAR(200),
        $1:country::VARCHAR(8),
        $1:city::VARCHAR(120),
        $1:customer_segment::VARCHAR(64),
        $1:loyalty_tier::VARCHAR(32),
        $1:signup_date::DATE,
        $1:is_active::BOOLEAN,
        COALESCE($1:is_deleted::BOOLEAN, FALSE),
        $1:created_at::TIMESTAMP_TZ,
        $1:updated_at::TIMESTAMP_TZ,
        METADATA$FILENAME
    FROM @STG_ADLS_SNOWFLAKE_EXPORT/customers/
)
FILE_FORMAT = (FORMAT_NAME = 'FF_PARQUET_SNAPPY')
ON_ERROR = 'ABORT_STATEMENT';

COPY INTO RAW.STG_ORDERS (
    order_id, customer_id, order_status, order_channel, currency,
    subtotal_amount, discount_amount, tax_amount, total_amount, shipping_country,
    store_id, campaign_id, order_timestamp, order_date, is_deleted, updated_at, _source_file
)
FROM (
    SELECT
        $1:order_id::VARCHAR(32),
        $1:customer_id::VARCHAR(32),
        $1:order_status::VARCHAR(32),
        $1:order_channel::VARCHAR(32),
        $1:currency::VARCHAR(8),
        $1:subtotal_amount::NUMBER(12, 2),
        $1:discount_amount::NUMBER(12, 2),
        $1:tax_amount::NUMBER(12, 2),
        $1:total_amount::NUMBER(12, 2),
        $1:shipping_country::VARCHAR(8),
        $1:store_id::VARCHAR(32),
        $1:campaign_id::VARCHAR(32),
        $1:order_timestamp::TIMESTAMP_TZ,
        $1:order_date::DATE,
        COALESCE($1:is_deleted::BOOLEAN, FALSE),
        $1:updated_at::TIMESTAMP_TZ,
        METADATA$FILENAME
    FROM @STG_ADLS_SNOWFLAKE_EXPORT/orders/
)
FILE_FORMAT = (FORMAT_NAME = 'FF_PARQUET_SNAPPY')
ON_ERROR = 'ABORT_STATEMENT';
