-- =============================================================================
-- Enterprise Data Lakehouse & ETL Platform - PostgreSQL Initialization Script
-- Creates OLTP source schema, metadata/checkpoint schema, and analytics schema.
-- Executed automatically on first PostgreSQL container boot.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS source_oltp;
CREATE SCHEMA IF NOT EXISTS metadata;
CREATE SCHEMA IF NOT EXISTS warehouse;

-- -----------------------------------------------------------------------------
-- 1. Source OLTP Tables (Simulated Retail/E-Commerce Operational Database)
-- -----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS source_oltp.customers (
    customer_id     VARCHAR(36) PRIMARY KEY,
    email           VARCHAR(255) NOT NULL UNIQUE,
    full_name       VARCHAR(255) NOT NULL,
    country         VARCHAR(64) NOT NULL,
    city            VARCHAR(128) NOT NULL,
    segment         VARCHAR(32) NOT NULL CHECK (segment IN ('consumer', 'corporate', 'vip')),
    signup_ts       TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS source_oltp.products (
    product_id      VARCHAR(36) PRIMARY KEY,
    sku             VARCHAR(64) NOT NULL UNIQUE,
    product_name    VARCHAR(255) NOT NULL,
    category        VARCHAR(128) NOT NULL,
    unit_price      NUMERIC(12, 2) NOT NULL CHECK (unit_price >= 0),
    cost_price      NUMERIC(12, 2) NOT NULL CHECK (cost_price >= 0),
    is_active       BOOLEAN NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS source_oltp.orders (
    order_id        VARCHAR(36) PRIMARY KEY,
    customer_id     VARCHAR(36) NOT NULL REFERENCES source_oltp.customers(customer_id),
    order_status    VARCHAR(32) NOT NULL CHECK (
        order_status IN ('pending', 'confirmed', 'shipped', 'delivered', 'cancelled', 'refunded')
    ),
    currency        CHAR(3) NOT NULL DEFAULT 'USD',
    subtotal_amount NUMERIC(14, 2) NOT NULL CHECK (subtotal_amount >= 0),
    discount_amount NUMERIC(14, 2) NOT NULL DEFAULT 0.00 CHECK (discount_amount >= 0),
    tax_amount      NUMERIC(14, 2) NOT NULL DEFAULT 0.00 CHECK (tax_amount >= 0),
    total_amount    NUMERIC(14, 2) NOT NULL CHECK (total_amount >= 0),
    order_ts        TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS source_oltp.order_items (
    order_item_id   VARCHAR(36) PRIMARY KEY,
    order_id        VARCHAR(36) NOT NULL REFERENCES source_oltp.orders(order_id),
    product_id      VARCHAR(36) NOT NULL REFERENCES source_oltp.products(product_id),
    quantity        INTEGER NOT NULL CHECK (quantity > 0),
    unit_price      NUMERIC(12, 2) NOT NULL CHECK (unit_price >= 0),
    line_total      NUMERIC(14, 2) NOT NULL CHECK (line_total >= 0),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS source_oltp.payments (
    payment_id      VARCHAR(36) PRIMARY KEY,
    order_id        VARCHAR(36) NOT NULL REFERENCES source_oltp.orders(order_id),
    payment_method  VARCHAR(32) NOT NULL CHECK (
        payment_method IN ('card', 'apple_pay', 'bank_transfer', 'cod')
    ),
    payment_status  VARCHAR(32) NOT NULL CHECK (
        payment_status IN ('authorized', 'captured', 'failed', 'refunded')
    ),
    amount          NUMERIC(14, 2) NOT NULL CHECK (amount >= 0),
    currency        CHAR(3) NOT NULL DEFAULT 'USD',
    paid_at         TIMESTAMPTZ,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS source_oltp.events (
    event_id        VARCHAR(36) PRIMARY KEY,
    customer_id     VARCHAR(36) REFERENCES source_oltp.customers(customer_id),
    session_id      VARCHAR(64) NOT NULL,
    event_type      VARCHAR(32) NOT NULL CHECK (
        event_type IN ('page_view', 'add_to_cart', 'checkout_started', 'purchase', 'search')
    ),
    product_id      VARCHAR(36) REFERENCES source_oltp.products(product_id),
    event_ts        TIMESTAMPTZ NOT NULL,
    ingest_ts       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    device_type     VARCHAR(32) NOT NULL CHECK (device_type IN ('web', 'ios', 'android')),
    country         VARCHAR(64) NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_orders_updated_at ON source_oltp.orders(updated_at);
CREATE INDEX IF NOT EXISTS idx_order_items_order_id ON source_oltp.order_items(order_id);
CREATE INDEX IF NOT EXISTS idx_payments_order_id ON source_oltp.payments(order_id);
CREATE INDEX IF NOT EXISTS idx_events_event_ts ON source_oltp.events(event_ts);

-- -----------------------------------------------------------------------------
-- 2. Metadata & Incremental Checkpointing Tables
-- -----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS metadata.ingestion_watermarks (
    source_name         VARCHAR(128) PRIMARY KEY,
    watermark_column    VARCHAR(64) NOT NULL,
    last_watermark_ts   TIMESTAMPTZ NOT NULL,
    last_run_id         VARCHAR(64),
    records_extracted   BIGINT NOT NULL DEFAULT 0,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS metadata.pipeline_runs (
    run_id              VARCHAR(64) PRIMARY KEY,
    pipeline_name       VARCHAR(128) NOT NULL,
    stage               VARCHAR(64) NOT NULL,
    status              VARCHAR(32) NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    started_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at         TIMESTAMPTZ,
    records_processed   BIGINT NOT NULL DEFAULT 0,
    error_message       TEXT,
    metadata_json       JSONB NOT NULL DEFAULT '{}'::jsonb
);
