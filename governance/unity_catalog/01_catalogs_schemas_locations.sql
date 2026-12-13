-- ==============================================================================
-- Unity Catalog Governance Setup: Catalogs, Schemas, Credentials, Locations
-- ==============================================================================

-- 1. Environment-isolated catalogs
CREATE CATALOG IF NOT EXISTS retail_dev
    COMMENT 'Development retail lakehouse catalog';
CREATE CATALOG IF NOT EXISTS retail_test
    COMMENT 'Staging/QA retail lakehouse catalog';
CREATE CATALOG IF NOT EXISTS retail_prod
    COMMENT 'Production retail lakehouse catalog';

-- 2. Medallion and governance schemas (shown for retail_prod; repeat for dev/test)
CREATE SCHEMA IF NOT EXISTS retail_prod.raw
    COMMENT 'Raw landing external tables mapped to ADLS Gen2 raw container';
CREATE SCHEMA IF NOT EXISTS retail_prod.bronze
    COMMENT 'Immutable Bronze Delta tables with ingestion metadata';
CREATE SCHEMA IF NOT EXISTS retail_prod.silver
    COMMENT 'Conformed, deduplicated Silver Delta tables with PII masking';
CREATE SCHEMA IF NOT EXISTS retail_prod.gold
    COMMENT 'Business-ready Gold aggregates serving Snowflake & Power BI';
CREATE SCHEMA IF NOT EXISTS retail_prod.quarantine
    COMMENT 'Rejected records with explicit rejection reasons';
CREATE SCHEMA IF NOT EXISTS retail_prod.governance
    COMMENT 'Row filters, masking functions, and audit views';

-- 3. Storage Credential & External Locations (Azure Databricks Access Connector)
-- NOTE: Requires Account/Metastore Admin privileges during Terraform/cloud provisioning.
CREATE STORAGE CREDENTIAL IF NOT EXISTS sc_adls_lakehouse_prod
    WITH AZURE_MANAGED_IDENTITY = (
        ACCESS_CONNECTOR_ID = '/subscriptions/<SUB_ID>/resourceGroups/rg-lakehouse-prod/providers/Microsoft.Databricks/accessConnectors/dbac-lakehouse-prod'
    );

CREATE EXTERNAL LOCATION IF NOT EXISTS ext_lakehouse_raw_prod
    URL 'abfss://lakehouse@stretaildatalakehouseprod.dfs.core.windows.net/raw'
    WITH (STORAGE CREDENTIAL sc_adls_lakehouse_prod)
    COMMENT 'External ADLS Gen2 raw zone';

CREATE EXTERNAL LOCATION IF NOT EXISTS ext_lakehouse_gold_prod
    URL 'abfss://lakehouse@stretaildatalakehouseprod.dfs.core.windows.net/gold'
    WITH (STORAGE CREDENTIAL sc_adls_lakehouse_prod)
    COMMENT 'External ADLS Gen2 gold zone';

-- 4. Example Managed vs External Table Declarations
CREATE TABLE IF NOT EXISTS retail_prod.silver.customers (
    customer_id STRING NOT NULL,
    email STRING NOT NULL,
    email_sha256 STRING NOT NULL,
    email_masked STRING NOT NULL,
    first_name STRING NOT NULL,
    last_name STRING NOT NULL,
    country STRING NOT NULL,
    city STRING NOT NULL,
    segment STRING NOT NULL,
    signup_date DATE NOT NULL,
    is_active BOOLEAN NOT NULL,
    is_deleted BOOLEAN NOT NULL,
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL
)
USING DELTA
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'delta.deletedFileRetentionDuration' = 'interval 30 days'
);

CREATE EXTERNAL TABLE IF NOT EXISTS retail_prod.gold.daily_orders (
    order_date DATE NOT NULL,
    order_channel STRING NOT NULL,
    order_status STRING NOT NULL,
    order_count BIGINT NOT NULL,
    unique_customers BIGINT NOT NULL,
    gross_subtotal DECIMAL(14, 2) NOT NULL,
    total_discounts DECIMAL(14, 2) NOT NULL,
    total_tax DECIMAL(14, 2) NOT NULL,
    total_revenue DECIMAL(14, 2) NOT NULL,
    avg_order_value DECIMAL(12, 2) NOT NULL
)
USING DELTA
LOCATION 'abfss://lakehouse@stretaildatalakehouseprod.dfs.core.windows.net/gold/daily_orders';
