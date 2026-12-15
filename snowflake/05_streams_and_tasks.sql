-- CONTINUOUS CDC PATTERN: Snowflake Streams + Tasks
-- Captures incremental inserts/updates on RAW.STG_ORDERS and merges idempotently into STAGING.CURATED_ORDERS.

USE ROLE SYSADMIN;
USE DATABASE ENTERPRISE_LAKEHOUSE_DEV;
USE WAREHOUSE TRANSFORM_WH;

CREATE OR REPLACE STREAM RAW.ORDERS_CDC_STREAM
    ON TABLE RAW.STG_ORDERS
    APPEND_ONLY = FALSE
    COMMENT = 'Tracks incremental changes landed by COPY INTO into RAW.STG_ORDERS';

CREATE TABLE IF NOT EXISTS STAGING.CURATED_ORDERS (
    order_id VARCHAR(32) PRIMARY KEY,
    customer_id VARCHAR(32) NOT NULL,
    order_status VARCHAR(32) NOT NULL,
    order_channel VARCHAR(32) NOT NULL,
    currency VARCHAR(8) NOT NULL,
    total_amount NUMBER(12, 2),
    shipping_country VARCHAR(8),
    order_date DATE,
    is_deleted BOOLEAN DEFAULT FALSE,
    updated_at TIMESTAMP_TZ
);

CREATE OR REPLACE TASK STAGING.TSK_MERGE_CURATED_ORDERS
    WAREHOUSE = TRANSFORM_WH
    SCHEDULE = '15 MINUTE'
    WHEN SYSTEM$STREAM_HAS_DATA('RAW.ORDERS_CDC_STREAM')
AS
MERGE INTO STAGING.CURATED_ORDERS AS tgt
USING (
    SELECT
        order_id,
        customer_id,
        LOWER(TRIM(order_status)) AS order_status,
        LOWER(TRIM(order_channel)) AS order_channel,
        UPPER(TRIM(currency)) AS currency,
        total_amount,
        UPPER(TRIM(shipping_country)) AS shipping_country,
        order_date,
        COALESCE(is_deleted, FALSE) AS is_deleted,
        updated_at
    FROM RAW.ORDERS_CDC_STREAM
    WHERE METADATA$ACTION IN ('INSERT', 'DELETE')
    QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC) = 1
) AS src
ON tgt.order_id = src.order_id
WHEN MATCHED AND src.is_deleted THEN
    UPDATE SET tgt.is_deleted = TRUE, tgt.order_status = 'cancelled', tgt.updated_at = src.updated_at
WHEN MATCHED AND src.updated_at >= tgt.updated_at THEN
    UPDATE SET
        tgt.customer_id = src.customer_id,
        tgt.order_status = src.order_status,
        tgt.order_channel = src.order_channel,
        tgt.currency = src.currency,
        tgt.total_amount = src.total_amount,
        tgt.shipping_country = src.shipping_country,
        tgt.order_date = src.order_date,
        tgt.is_deleted = src.is_deleted,
        tgt.updated_at = src.updated_at
WHEN NOT MATCHED THEN
    INSERT (order_id, customer_id, order_status, order_channel, currency, total_amount, shipping_country, order_date, is_deleted, updated_at)
    VALUES (src.order_id, src.customer_id, src.order_status, src.order_channel, src.currency, src.total_amount, src.shipping_country, src.order_date, src.is_deleted, src.updated_at);
