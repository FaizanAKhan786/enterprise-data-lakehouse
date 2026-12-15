-- ALTERNATIVE / EVENT-DRIVEN PATH: Snowpipe Auto-Ingest from Azure Event Grid
-- Note: Primary scheduled batch integration uses COPY INTO via ADF/Airflow (`02_stages_storage_integration_copy.sql`).
-- Use Snowpipe when streaming customer_activity events or intraday micro-batches arrive continuously in ADLS Gen2.

USE ROLE ACCOUNTADMIN;

CREATE NOTIFICATION INTEGRATION IF NOT EXISTS AZURE_EVENTGRID_EVENTS_INT
    ENABLED = TRUE
    TYPE = QUEUE
    NOTIFICATION_PROVIDER = 'AZURE_STORAGE_QUEUE'
    AZURE_STORAGE_QUEUE_PRIMARY_URI = 'https://stlakehousedev.queue.core.windows.net/snowpipe-events'
    AZURE_TENANT_ID = '<AZURE_TENANT_ID>';

GRANT USAGE ON INTEGRATION AZURE_EVENTGRID_EVENTS_INT TO ROLE SYSADMIN;

USE ROLE SYSADMIN;
USE DATABASE ENTERPRISE_LAKEHOUSE_DEV;
USE SCHEMA RAW;

CREATE TABLE IF NOT EXISTS RAW.STG_EVENTS_STREAM (
    event_id VARCHAR(64) NOT NULL,
    customer_id VARCHAR(32),
    session_id VARCHAR(64),
    event_type VARCHAR(64),
    page_url VARCHAR(512),
    device_type VARCHAR(32),
    event_timestamp TIMESTAMP_TZ,
    _ingested_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
    _source_file VARCHAR(512)
);

CREATE OR REPLACE PIPE RAW.PIPE_CUSTOMER_EVENTS
    AUTO_INGEST = TRUE
    INTEGRATION = 'AZURE_EVENTGRID_EVENTS_INT'
    COMMENT = 'Event-driven micro-batch ingest for clickstream events JSONL files'
AS
COPY INTO RAW.STG_EVENTS_STREAM (
    event_id, customer_id, session_id, event_type, page_url, device_type, event_timestamp, _source_file
)
FROM (
    SELECT
        $1:event_id::VARCHAR(64),
        $1:customer_id::VARCHAR(32),
        $1:session_id::VARCHAR(64),
        $1:event_type::VARCHAR(64),
        $1:page_url::VARCHAR(512),
        $1:device_type::VARCHAR(32),
        $1:event_timestamp::TIMESTAMP_TZ,
        METADATA$FILENAME
    FROM @STG_ADLS_SNOWFLAKE_EXPORT/events/
)
FILE_FORMAT = (FORMAT_NAME = 'FF_JSONL_RAW');
