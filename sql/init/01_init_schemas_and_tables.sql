-- ==============================================================================
-- Enterprise Data Lakehouse - PostgreSQL Initialization Script
-- Initializes source OLTP schema (raw_src), warehouse schema (analytics_dw),
-- and pipeline audit/watermark schema (etl_audit).
-- Safe to run multiple times (idempotent).
-- ==============================================================================

CREATE SCHEMA IF NOT EXISTS raw_src;
CREATE SCHEMA IF NOT EXISTS analytics_dw;
CREATE SCHEMA IF NOT EXISTS etl_audit;

-- ------------------------------------------------------------------------------
-- Operational Source Tables (raw_src)
-- ------------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS raw_src.customers (
    customer_id VARCHAR(36) PRIMARY KEY,
    email VARCHAR(255) NOT NULL UNIQUE,
    first_name VARCHAR(100) NOT NULL,
    last_name VARCHAR(100) NOT NULL,
    country VARCHAR(100) NOT NULL,
    city VARCHAR(100) NOT NULL,
    segment VARCHAR(50) NOT NULL,
    signup_date DATE NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_raw_customers_updated_at
    ON raw_src.customers (updated_at);

CREATE TABLE IF NOT EXISTS raw_src.products (
    product_id VARCHAR(36) PRIMARY KEY,
    sku VARCHAR(64) NOT NULL UNIQUE,
    product_name VARCHAR(255) NOT NULL,
    category VARCHAR(100) NOT NULL,
    subcategory VARCHAR(100) NOT NULL,
    brand VARCHAR(100) NOT NULL,
    unit_price NUMERIC(12, 2) NOT NULL CHECK (unit_price >= 0),
    cost_price NUMERIC(12, 2) NOT NULL CHECK (cost_price >= 0),
    currency CHAR(3) NOT NULL DEFAULT 'USD',
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_raw_products_updated_at
    ON raw_src.products (updated_at);

CREATE TABLE IF NOT EXISTS raw_src.orders (
    order_id VARCHAR(36) PRIMARY KEY,
    customer_id VARCHAR(36) NOT NULL REFERENCES raw_src.customers (customer_id),
    order_status VARCHAR(32) NOT NULL,
    order_channel VARCHAR(32) NOT NULL,
    currency CHAR(3) NOT NULL DEFAULT 'USD',
    subtotal_amount NUMERIC(12, 2) NOT NULL CHECK (subtotal_amount >= 0),
    discount_amount NUMERIC(12, 2) NOT NULL DEFAULT 0.00 CHECK (discount_amount >= 0),
    tax_amount NUMERIC(12, 2) NOT NULL DEFAULT 0.00 CHECK (tax_amount >= 0),
    total_amount NUMERIC(12, 2) NOT NULL CHECK (total_amount >= 0),
    shipping_country VARCHAR(100) NOT NULL,
    order_timestamp TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_raw_orders_updated_at
    ON raw_src.orders (updated_at);
CREATE INDEX IF NOT EXISTS idx_raw_orders_customer_id
    ON raw_src.orders (customer_id);

CREATE TABLE IF NOT EXISTS raw_src.order_items (
    order_item_id VARCHAR(36) PRIMARY KEY,
    order_id VARCHAR(36) NOT NULL REFERENCES raw_src.orders (order_id),
    product_id VARCHAR(36) NOT NULL REFERENCES raw_src.products (product_id),
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(12, 2) NOT NULL CHECK (unit_price >= 0),
    discount_amount NUMERIC(12, 2) NOT NULL DEFAULT 0.00 CHECK (discount_amount >= 0),
    line_total NUMERIC(12, 2) NOT NULL CHECK (line_total >= 0),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_raw_order_items_updated_at
    ON raw_src.order_items (updated_at);
CREATE INDEX IF NOT EXISTS idx_raw_order_items_order_id
    ON raw_src.order_items (order_id);

CREATE TABLE IF NOT EXISTS raw_src.payments (
    payment_id VARCHAR(36) PRIMARY KEY,
    order_id VARCHAR(36) NOT NULL REFERENCES raw_src.orders (order_id),
    payment_method VARCHAR(32) NOT NULL,
    payment_status VARCHAR(32) NOT NULL,
    amount NUMERIC(12, 2) NOT NULL CHECK (amount >= 0),
    currency CHAR(3) NOT NULL DEFAULT 'USD',
    transaction_ref VARCHAR(128) NOT NULL UNIQUE,
    paid_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_raw_payments_updated_at
    ON raw_src.payments (updated_at);
CREATE INDEX IF NOT EXISTS idx_raw_payments_order_id
    ON raw_src.payments (order_id);

CREATE TABLE IF NOT EXISTS raw_src.events (
    event_id VARCHAR(36) PRIMARY KEY,
    customer_id VARCHAR(36) REFERENCES raw_src.customers (customer_id),
    session_id VARCHAR(64) NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    product_id VARCHAR(36) REFERENCES raw_src.products (product_id),
    page_url VARCHAR(512) NOT NULL,
    device_type VARCHAR(32) NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_raw_events_timestamp
    ON raw_src.events (event_timestamp);

-- ------------------------------------------------------------------------------
-- Audit & Watermark Tables (etl_audit)
-- ------------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS etl_audit.etl_watermarks (
    pipeline_name VARCHAR(128) NOT NULL,
    entity_name VARCHAR(128) NOT NULL,
    watermark_column VARCHAR(128) NOT NULL,
    watermark_value TIMESTAMPTZ NOT NULL,
    last_run_id VARCHAR(64) NOT NULL,
    records_processed BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (pipeline_name, entity_name)
);

CREATE TABLE IF NOT EXISTS etl_audit.pipeline_runs (
    run_id VARCHAR(64) PRIMARY KEY,
    pipeline_name VARCHAR(128) NOT NULL,
    stage VARCHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    records_read BIGINT NOT NULL DEFAULT 0,
    records_written BIGINT NOT NULL DEFAULT 0,
    error_message TEXT,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS etl_audit.data_quality_checks (
    check_id BIGSERIAL PRIMARY KEY,
    run_id VARCHAR(64) NOT NULL REFERENCES etl_audit.pipeline_runs (run_id),
    dataset_name VARCHAR(128) NOT NULL,
    check_name VARCHAR(128) NOT NULL,
    passed BOOLEAN NOT NULL,
    observed_value TEXT,
    expected_value TEXT,
    checked_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
