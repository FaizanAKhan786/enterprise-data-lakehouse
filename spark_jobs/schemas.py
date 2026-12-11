"""Explicit PySpark StructType schemas for landing/Bronze/Silver lakehouse tables."""

from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Raw landing JSONL schemas (strings/primitives + ingestion audit fields)
LANDING_SCHEMAS: dict[str, StructType] = {
    "customers": StructType(
        [
            StructField("customer_id", StringType(), False),
            StructField("email", StringType(), True),
            StructField("first_name", StringType(), True),
            StructField("last_name", StringType(), True),
            StructField("country", StringType(), True),
            StructField("city", StringType(), True),
            StructField("segment", StringType(), True),
            StructField("signup_date", StringType(), True),
            StructField("is_active", BooleanType(), True),
            StructField("created_at", StringType(), True),
            StructField("updated_at", StringType(), True),
            StructField("_ingested_at", StringType(), True),
            StructField("_run_id", StringType(), True),
            StructField("_source_type", StringType(), True),
        ]
    ),
    "products": StructType(
        [
            StructField("product_id", StringType(), False),
            StructField("sku", StringType(), True),
            StructField("product_name", StringType(), True),
            StructField("category", StringType(), True),
            StructField("subcategory", StringType(), True),
            StructField("brand", StringType(), True),
            StructField("unit_price", StringType(), True),
            StructField("cost_price", StringType(), True),
            StructField("currency", StringType(), True),
            StructField("is_active", BooleanType(), True),
            StructField("created_at", StringType(), True),
            StructField("updated_at", StringType(), True),
            StructField("_ingested_at", StringType(), True),
            StructField("_run_id", StringType(), True),
            StructField("_source_type", StringType(), True),
        ]
    ),
    "orders": StructType(
        [
            StructField("order_id", StringType(), False),
            StructField("customer_id", StringType(), True),
            StructField("order_status", StringType(), True),
            StructField("order_channel", StringType(), True),
            StructField("currency", StringType(), True),
            StructField("subtotal_amount", StringType(), True),
            StructField("discount_amount", StringType(), True),
            StructField("tax_amount", StringType(), True),
            StructField("total_amount", StringType(), True),
            StructField("shipping_country", StringType(), True),
            StructField("order_timestamp", StringType(), True),
            StructField("updated_at", StringType(), True),
            StructField("_ingested_at", StringType(), True),
            StructField("_run_id", StringType(), True),
            StructField("_source_type", StringType(), True),
        ]
    ),
    "order_items": StructType(
        [
            StructField("order_item_id", StringType(), False),
            StructField("order_id", StringType(), True),
            StructField("product_id", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("unit_price", StringType(), True),
            StructField("discount_amount", StringType(), True),
            StructField("line_total", StringType(), True),
            StructField("created_at", StringType(), True),
            StructField("updated_at", StringType(), True),
            StructField("_ingested_at", StringType(), True),
            StructField("_run_id", StringType(), True),
            StructField("_source_type", StringType(), True),
        ]
    ),
    "payments": StructType(
        [
            StructField("payment_id", StringType(), False),
            StructField("order_id", StringType(), True),
            StructField("payment_method", StringType(), True),
            StructField("payment_status", StringType(), True),
            StructField("amount", StringType(), True),
            StructField("currency", StringType(), True),
            StructField("transaction_ref", StringType(), True),
            StructField("paid_at", StringType(), True),
            StructField("updated_at", StringType(), True),
            StructField("_ingested_at", StringType(), True),
            StructField("_run_id", StringType(), True),
            StructField("_source_type", StringType(), True),
        ]
    ),
    "events": StructType(
        [
            StructField("event_id", StringType(), False),
            StructField("customer_id", StringType(), True),
            StructField("session_id", StringType(), True),
            StructField("event_type", StringType(), True),
            StructField("product_id", StringType(), True),
            StructField("page_url", StringType(), True),
            StructField("device_type", StringType(), True),
            StructField("event_timestamp", StringType(), True),
            StructField("_ingested_at", StringType(), True),
            StructField("_run_id", StringType(), True),
            StructField("_source_type", StringType(), True),
        ]
    ),
}

# Target Silver schemas (documented reference contracts)
SILVER_SCHEMAS: dict[str, StructType] = {
    "customers": StructType(
        [
            StructField("customer_id", StringType(), False),
            StructField("email", StringType(), False),
            StructField("first_name", StringType(), False),
            StructField("last_name", StringType(), False),
            StructField("country", StringType(), False),
            StructField("city", StringType(), False),
            StructField("segment", StringType(), False),
            StructField("signup_date", DateType(), False),
            StructField("is_active", BooleanType(), False),
            StructField("created_at", TimestampType(), False),
            StructField("updated_at", TimestampType(), False),
            StructField("_silver_updated_at", TimestampType(), False),
        ]
    ),
    "products": StructType(
        [
            StructField("product_id", StringType(), False),
            StructField("sku", StringType(), False),
            StructField("product_name", StringType(), False),
            StructField("category", StringType(), False),
            StructField("subcategory", StringType(), False),
            StructField("brand", StringType(), False),
            StructField("unit_price", DecimalType(12, 2), False),
            StructField("cost_price", DecimalType(12, 2), False),
            StructField("unit_margin", DecimalType(12, 2), False),
            StructField("currency", StringType(), False),
            StructField("is_active", BooleanType(), False),
            StructField("created_at", TimestampType(), False),
            StructField("updated_at", TimestampType(), False),
            StructField("_silver_updated_at", TimestampType(), False),
        ]
    ),
    "orders": StructType(
        [
            StructField("order_id", StringType(), False),
            StructField("customer_id", StringType(), False),
            StructField("order_status", StringType(), False),
            StructField("order_channel", StringType(), False),
            StructField("currency", StringType(), False),
            StructField("subtotal_amount", DecimalType(12, 2), False),
            StructField("discount_amount", DecimalType(12, 2), False),
            StructField("tax_amount", DecimalType(12, 2), False),
            StructField("total_amount", DecimalType(12, 2), False),
            StructField("shipping_country", StringType(), False),
            StructField("order_timestamp", TimestampType(), False),
            StructField("order_date", DateType(), False),
            StructField("updated_at", TimestampType(), False),
            StructField("_silver_updated_at", TimestampType(), False),
        ]
    ),
    "order_items": StructType(
        [
            StructField("order_item_id", StringType(), False),
            StructField("order_id", StringType(), False),
            StructField("product_id", StringType(), False),
            StructField("quantity", IntegerType(), False),
            StructField("unit_price", DecimalType(12, 2), False),
            StructField("discount_amount", DecimalType(12, 2), False),
            StructField("line_total", DecimalType(12, 2), False),
            StructField("created_at", TimestampType(), False),
            StructField("updated_at", TimestampType(), False),
            StructField("_silver_updated_at", TimestampType(), False),
        ]
    ),
    "payments": StructType(
        [
            StructField("payment_id", StringType(), False),
            StructField("order_id", StringType(), False),
            StructField("payment_method", StringType(), False),
            StructField("payment_status", StringType(), False),
            StructField("amount", DecimalType(12, 2), False),
            StructField("currency", StringType(), False),
            StructField("transaction_ref", StringType(), False),
            StructField("paid_at", TimestampType(), True),
            StructField("updated_at", TimestampType(), False),
            StructField("_silver_updated_at", TimestampType(), False),
        ]
    ),
    "events": StructType(
        [
            StructField("event_id", StringType(), False),
            StructField("customer_id", StringType(), True),
            StructField("session_id", StringType(), False),
            StructField("event_type", StringType(), False),
            StructField("product_id", StringType(), True),
            StructField("page_url", StringType(), False),
            StructField("device_type", StringType(), False),
            StructField("event_timestamp", TimestampType(), False),
            StructField("event_date", DateType(), False),
            StructField("_silver_updated_at", TimestampType(), False),
        ]
    ),
}
