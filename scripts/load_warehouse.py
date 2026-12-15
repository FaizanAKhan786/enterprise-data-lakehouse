"""Bounded, atomic warehouse loader for PostgreSQL `analytics_dw` and Snowflake Parquet staging.

Replaces unbounded Spark `collect()` with bounded iterator batching, PostgreSQL
`COPY ... FROM STDIN` into isolated staging tables, atomic transactional
publication (preserving existing reporting tables if a refresh fails), and
consistent Delta-version-pinned Parquet exports for Snowflake ingestion.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import time
from collections.abc import Iterable, Iterator
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import psycopg
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import configure_logging, get_logger, get_settings
from spark_jobs.session import build_spark_session


@dataclass(frozen=True)
class WarehouseTableSpec:
    """Mapping between a Delta source layer/table and a PostgreSQL `analytics_dw` table."""

    layer: str
    delta_name: str
    pg_table: str
    primary_keys: tuple[str, ...]
    columns: tuple[str, ...]
    ddl_columns: str
    optional: bool = False


WAREHOUSE_TABLE_SPECS: tuple[WarehouseTableSpec, ...] = (
    WarehouseTableSpec(
        layer="silver",
        delta_name="customers",
        pg_table="stg_customers",
        primary_keys=("customer_id",),
        columns=(
            "customer_id",
            "email",
            "email_sha256",
            "email_masked",
            "first_name",
            "last_name",
            "country",
            "city",
            "segment",
            "loyalty_tier",
            "signup_date",
            "is_active",
            "is_deleted",
            "created_at",
            "updated_at",
        ),
        ddl_columns="""
            customer_id VARCHAR(64) PRIMARY KEY,
            email VARCHAR(255) NOT NULL,
            email_sha256 VARCHAR(64),
            email_masked VARCHAR(255),
            first_name VARCHAR(100) NOT NULL,
            last_name VARCHAR(100) NOT NULL,
            country VARCHAR(16) NOT NULL,
            city VARCHAR(100) NOT NULL,
            segment VARCHAR(50) NOT NULL,
            loyalty_tier VARCHAR(32),
            signup_date DATE NOT NULL,
            is_active BOOLEAN NOT NULL,
            is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
            created_at TIMESTAMPTZ NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL,
            _loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        """,
    ),
    WarehouseTableSpec(
        layer="silver",
        delta_name="products",
        pg_table="stg_products",
        primary_keys=("product_id",),
        columns=(
            "product_id",
            "sku",
            "product_name",
            "category",
            "subcategory",
            "brand",
            "supplier_id",
            "unit_price",
            "cost_price",
            "unit_margin",
            "currency",
            "is_active",
            "created_at",
            "updated_at",
        ),
        ddl_columns="""
            product_id VARCHAR(64) PRIMARY KEY,
            sku VARCHAR(64) NOT NULL,
            product_name VARCHAR(255) NOT NULL,
            category VARCHAR(100) NOT NULL,
            subcategory VARCHAR(100) NOT NULL,
            brand VARCHAR(100) NOT NULL,
            supplier_id VARCHAR(64),
            unit_price NUMERIC(12, 2) NOT NULL,
            cost_price NUMERIC(12, 2) NOT NULL,
            unit_margin NUMERIC(12, 2) NOT NULL,
            currency CHAR(3) NOT NULL,
            is_active BOOLEAN NOT NULL,
            created_at TIMESTAMPTZ NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL,
            _loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        """,
    ),
    WarehouseTableSpec(
        layer="silver",
        delta_name="orders",
        pg_table="stg_orders",
        primary_keys=("order_id",),
        columns=(
            "order_id",
            "customer_id",
            "store_id",
            "campaign_id",
            "order_status",
            "order_channel",
            "currency",
            "subtotal_amount",
            "discount_amount",
            "tax_amount",
            "total_amount",
            "shipping_country",
            "is_deleted",
            "order_timestamp",
            "order_date",
            "updated_at",
        ),
        ddl_columns="""
            order_id VARCHAR(64) PRIMARY KEY,
            customer_id VARCHAR(64) NOT NULL,
            store_id VARCHAR(64),
            campaign_id VARCHAR(64),
            order_status VARCHAR(32) NOT NULL,
            order_channel VARCHAR(32) NOT NULL,
            currency CHAR(3) NOT NULL,
            subtotal_amount NUMERIC(12, 2) NOT NULL,
            discount_amount NUMERIC(12, 2) NOT NULL,
            tax_amount NUMERIC(12, 2) NOT NULL,
            total_amount NUMERIC(12, 2) NOT NULL,
            shipping_country VARCHAR(16) NOT NULL,
            is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
            order_timestamp TIMESTAMPTZ NOT NULL,
            order_date DATE NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL,
            _loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        """,
    ),
    WarehouseTableSpec(
        layer="silver",
        delta_name="order_items",
        pg_table="stg_order_items",
        primary_keys=("order_item_id",),
        columns=(
            "order_item_id",
            "order_id",
            "product_id",
            "quantity",
            "unit_price",
            "discount_amount",
            "line_total",
            "created_at",
            "updated_at",
        ),
        ddl_columns="""
            order_item_id VARCHAR(64) PRIMARY KEY,
            order_id VARCHAR(64) NOT NULL,
            product_id VARCHAR(64) NOT NULL,
            quantity INTEGER NOT NULL,
            unit_price NUMERIC(12, 2) NOT NULL,
            discount_amount NUMERIC(12, 2) NOT NULL,
            line_total NUMERIC(12, 2) NOT NULL,
            created_at TIMESTAMPTZ NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL,
            _loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        """,
    ),
    WarehouseTableSpec(
        layer="silver",
        delta_name="payments",
        pg_table="stg_payments",
        primary_keys=("payment_id",),
        columns=(
            "payment_id",
            "order_id",
            "payment_method",
            "payment_status",
            "amount",
            "currency",
            "transaction_ref",
            "paid_at",
            "updated_at",
        ),
        ddl_columns="""
            payment_id VARCHAR(64) PRIMARY KEY,
            order_id VARCHAR(64) NOT NULL,
            payment_method VARCHAR(32) NOT NULL,
            payment_status VARCHAR(32) NOT NULL,
            amount NUMERIC(12, 2) NOT NULL,
            currency CHAR(3) NOT NULL,
            transaction_ref VARCHAR(128) NOT NULL,
            paid_at TIMESTAMPTZ,
            updated_at TIMESTAMPTZ NOT NULL,
            _loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        """,
    ),
    WarehouseTableSpec(
        layer="gold",
        delta_name="daily_orders",
        pg_table="gold_daily_orders",
        primary_keys=("order_date", "order_channel", "order_status"),
        columns=(
            "order_date",
            "order_channel",
            "order_status",
            "order_count",
            "unique_customers",
            "gross_subtotal",
            "total_discounts",
            "total_tax",
            "total_revenue",
            "avg_order_value",
        ),
        ddl_columns="""
            order_date DATE NOT NULL,
            order_channel VARCHAR(32) NOT NULL,
            order_status VARCHAR(32) NOT NULL,
            order_count BIGINT NOT NULL,
            unique_customers BIGINT NOT NULL,
            gross_subtotal NUMERIC(14, 2) NOT NULL,
            total_discounts NUMERIC(14, 2) NOT NULL,
            total_tax NUMERIC(14, 2) NOT NULL,
            total_revenue NUMERIC(14, 2) NOT NULL,
            avg_order_value NUMERIC(12, 2) NOT NULL,
            PRIMARY KEY (order_date, order_channel, order_status)
        """,
    ),
    WarehouseTableSpec(
        layer="gold",
        delta_name="revenue_summary",
        pg_table="gold_revenue_summary",
        primary_keys=("order_month", "shipping_country", "currency"),
        columns=(
            "order_month",
            "shipping_country",
            "currency",
            "total_orders",
            "active_orders",
            "cancelled_orders",
            "gross_revenue",
            "net_revenue",
            "captured_payments_amount",
            "refunded_payments_amount",
            "cancellation_rate_pct",
        ),
        ddl_columns="""
            order_month VARCHAR(7) NOT NULL,
            shipping_country VARCHAR(16) NOT NULL,
            currency CHAR(3) NOT NULL,
            total_orders BIGINT NOT NULL,
            active_orders BIGINT NOT NULL,
            cancelled_orders BIGINT NOT NULL,
            gross_revenue NUMERIC(14, 2) NOT NULL,
            net_revenue NUMERIC(14, 2) NOT NULL,
            captured_payments_amount NUMERIC(14, 2) NOT NULL,
            refunded_payments_amount NUMERIC(14, 2) NOT NULL,
            cancellation_rate_pct NUMERIC(6, 2) NOT NULL,
            PRIMARY KEY (order_month, shipping_country, currency)
        """,
    ),
    WarehouseTableSpec(
        layer="gold",
        delta_name="customer_lifetime_value",
        pg_table="gold_customer_lifetime_value",
        primary_keys=("customer_id",),
        columns=(
            "customer_id",
            "email",
            "country",
            "city",
            "segment",
            "signup_date",
            "is_active",
            "total_orders",
            "completed_orders",
            "cancelled_orders",
            "lifetime_gross_spend",
            "lifetime_net_spend",
            "avg_order_value",
            "first_order_at",
            "last_order_at",
            "total_events",
            "customer_tier",
        ),
        ddl_columns="""
            customer_id VARCHAR(64) PRIMARY KEY,
            email VARCHAR(255) NOT NULL,
            country VARCHAR(16) NOT NULL,
            city VARCHAR(100) NOT NULL,
            segment VARCHAR(50) NOT NULL,
            signup_date DATE NOT NULL,
            is_active BOOLEAN NOT NULL,
            total_orders BIGINT NOT NULL,
            completed_orders BIGINT NOT NULL,
            cancelled_orders BIGINT NOT NULL,
            lifetime_gross_spend NUMERIC(14, 2) NOT NULL,
            lifetime_net_spend NUMERIC(14, 2) NOT NULL,
            avg_order_value NUMERIC(12, 2) NOT NULL,
            first_order_at TIMESTAMPTZ,
            last_order_at TIMESTAMPTZ,
            total_events BIGINT NOT NULL,
            customer_tier VARCHAR(16) NOT NULL
        """,
    ),
    WarehouseTableSpec(
        layer="gold",
        delta_name="product_sales",
        pg_table="gold_product_sales",
        primary_keys=("product_id",),
        columns=(
            "product_id",
            "sku",
            "product_name",
            "category",
            "subcategory",
            "brand",
            "order_line_count",
            "total_units_sold",
            "gross_item_revenue",
            "total_item_discount",
            "net_item_revenue",
            "estimated_cost",
            "estimated_gross_profit",
            "avg_selling_price",
        ),
        ddl_columns="""
            product_id VARCHAR(64) PRIMARY KEY,
            sku VARCHAR(64) NOT NULL,
            product_name VARCHAR(255) NOT NULL,
            category VARCHAR(100) NOT NULL,
            subcategory VARCHAR(100) NOT NULL,
            brand VARCHAR(100) NOT NULL,
            order_line_count BIGINT NOT NULL,
            total_units_sold BIGINT NOT NULL,
            gross_item_revenue NUMERIC(14, 2) NOT NULL,
            total_item_discount NUMERIC(14, 2) NOT NULL,
            net_item_revenue NUMERIC(14, 2) NOT NULL,
            estimated_cost NUMERIC(14, 2) NOT NULL,
            estimated_gross_profit NUMERIC(14, 2) NOT NULL,
            avg_selling_price NUMERIC(12, 2) NOT NULL
        """,
    ),
    WarehouseTableSpec(
        layer="silver",
        delta_name="events",
        pg_table="stg_events",
        primary_keys=("event_id",),
        columns=("event_id", "customer_id", "session_id", "event_type", "product_id", "page_url", "device_type", "event_timestamp"),
        ddl_columns="event_id VARCHAR(64) PRIMARY KEY, customer_id VARCHAR(64), session_id VARCHAR(64) NOT NULL, event_type VARCHAR(64) NOT NULL, product_id VARCHAR(64), page_url VARCHAR(512), device_type VARCHAR(32), event_timestamp TIMESTAMPTZ NOT NULL, _loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()",
        optional=True,
    ),
    WarehouseTableSpec(
        layer="silver",
        delta_name="refunds",
        pg_table="stg_refunds",
        primary_keys=("refund_id",),
        columns=("refund_id", "order_id", "payment_id", "refund_amount", "currency", "refund_reason", "refund_status", "refunded_at", "updated_at"),
        ddl_columns="refund_id VARCHAR(64) PRIMARY KEY, order_id VARCHAR(64) NOT NULL, payment_id VARCHAR(64) NOT NULL, refund_amount NUMERIC(12,2) NOT NULL, currency CHAR(3) NOT NULL, refund_reason VARCHAR(100), refund_status VARCHAR(32) NOT NULL, refunded_at TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL, _loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()",
        optional=True,
    ),
    WarehouseTableSpec(
        layer="silver",
        delta_name="returns",
        pg_table="stg_returns",
        primary_keys=("return_id",),
        columns=("return_id", "order_id", "order_item_id", "product_id", "customer_id", "return_reason", "return_status", "quantity_returned", "returned_at", "updated_at"),
        ddl_columns="return_id VARCHAR(64) PRIMARY KEY, order_id VARCHAR(64) NOT NULL, order_item_id VARCHAR(64) NOT NULL, product_id VARCHAR(64) NOT NULL, customer_id VARCHAR(64) NOT NULL, return_reason VARCHAR(100), return_status VARCHAR(32) NOT NULL, quantity_returned INTEGER NOT NULL, returned_at TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL, _loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()",
        optional=True,
    ),
    WarehouseTableSpec(
        layer="silver",
        delta_name="inventory",
        pg_table="stg_inventory",
        primary_keys=("inventory_id",),
        columns=("inventory_id", "product_id", "store_id", "quantity_on_hand", "reorder_level", "unit_cost", "snapshot_date", "updated_at"),
        ddl_columns="inventory_id VARCHAR(64) PRIMARY KEY, product_id VARCHAR(64) NOT NULL, store_id VARCHAR(64) NOT NULL, quantity_on_hand INTEGER NOT NULL, reorder_level INTEGER NOT NULL, unit_cost NUMERIC(12,2) NOT NULL, snapshot_date DATE NOT NULL, updated_at TIMESTAMPTZ NOT NULL",
        optional=True,
    ),
    WarehouseTableSpec(
        layer="silver",
        delta_name="stores",
        pg_table="stg_stores",
        primary_keys=("store_id",),
        columns=("store_id", "store_code", "store_name", "store_type", "country", "city", "region", "opened_date", "is_active", "updated_at"),
        ddl_columns="store_id VARCHAR(64) PRIMARY KEY, store_code VARCHAR(32) NOT NULL, store_name VARCHAR(128) NOT NULL, store_type VARCHAR(32) NOT NULL, country VARCHAR(16) NOT NULL, city VARCHAR(100) NOT NULL, region VARCHAR(64) NOT NULL, opened_date DATE NOT NULL, is_active BOOLEAN NOT NULL, updated_at TIMESTAMPTZ NOT NULL",
        optional=True,
    ),
    WarehouseTableSpec(
        layer="silver",
        delta_name="suppliers",
        pg_table="stg_suppliers",
        primary_keys=("supplier_id",),
        columns=("supplier_id", "supplier_code", "supplier_name", "country", "lead_time_days", "reliability_score", "is_active", "updated_at"),
        ddl_columns="supplier_id VARCHAR(64) PRIMARY KEY, supplier_code VARCHAR(32) NOT NULL, supplier_name VARCHAR(128) NOT NULL, country VARCHAR(16) NOT NULL, lead_time_days INTEGER NOT NULL, reliability_score NUMERIC(5,4) NOT NULL, is_active BOOLEAN NOT NULL, updated_at TIMESTAMPTZ NOT NULL",
        optional=True,
    ),
    WarehouseTableSpec(
        layer="silver",
        delta_name="employees",
        pg_table="stg_employees",
        primary_keys=("employee_id",),
        columns=("employee_id", "store_id", "first_name", "last_name", "role", "hire_date", "is_active", "updated_at"),
        ddl_columns="employee_id VARCHAR(64) PRIMARY KEY, store_id VARCHAR(64) NOT NULL, first_name VARCHAR(100) NOT NULL, last_name VARCHAR(100) NOT NULL, role VARCHAR(64) NOT NULL, hire_date DATE NOT NULL, is_active BOOLEAN NOT NULL, updated_at TIMESTAMPTZ NOT NULL",
        optional=True,
    ),
    WarehouseTableSpec(
        layer="silver",
        delta_name="campaigns",
        pg_table="stg_campaigns",
        primary_keys=("campaign_id",),
        columns=("campaign_id", "campaign_name", "channel", "budget_amount", "spend_amount", "currency", "start_date", "end_date", "updated_at"),
        ddl_columns="campaign_id VARCHAR(64) PRIMARY KEY, campaign_name VARCHAR(128) NOT NULL, channel VARCHAR(32) NOT NULL, budget_amount NUMERIC(12,2) NOT NULL, spend_amount NUMERIC(12,2) NOT NULL, currency CHAR(3) NOT NULL, start_date DATE NOT NULL, end_date DATE NOT NULL, updated_at TIMESTAMPTZ NOT NULL",
        optional=True,
    ),
    WarehouseTableSpec(
        layer="silver",
        delta_name="shipping",
        pg_table="stg_shipping",
        primary_keys=("shipment_id",),
        columns=("shipment_id", "order_id", "carrier", "service_level", "shipping_cost", "shipped_at", "delivered_at", "shipment_status", "updated_at"),
        ddl_columns="shipment_id VARCHAR(64) PRIMARY KEY, order_id VARCHAR(64) NOT NULL, carrier VARCHAR(64) NOT NULL, service_level VARCHAR(32) NOT NULL, shipping_cost NUMERIC(12,2) NOT NULL, shipped_at TIMESTAMPTZ, delivered_at TIMESTAMPTZ, shipment_status VARCHAR(32) NOT NULL, updated_at TIMESTAMPTZ NOT NULL",
        optional=True,
    ),
    WarehouseTableSpec(
        layer="silver",
        delta_name="fx_rates",
        pg_table="stg_fx_rates",
        primary_keys=("rate_id",),
        columns=("rate_id", "base_currency", "target_currency", "rate", "rate_date", "fetched_at"),
        ddl_columns="rate_id VARCHAR(64) PRIMARY KEY, base_currency CHAR(3) NOT NULL, target_currency CHAR(3) NOT NULL, rate NUMERIC(10,4) NOT NULL, rate_date DATE NOT NULL, fetched_at TIMESTAMPTZ NOT NULL",
        optional=True,
    ),
)


@dataclass(frozen=True)
class WarehouseLoadResult:
    """Telemetry for a single table warehouse load."""

    table_name: str
    layer: str
    target_mode: str
    rows_loaded: int
    batches_processed: int
    delta_version: int | None
    elapsed_ms: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def build_upsert_sql(schema: str, spec: WarehouseTableSpec) -> str:
    """Generate an idempotent PostgreSQL ON CONFLICT DO UPDATE statement."""
    cols_csv = ", ".join(spec.columns)
    placeholders = ", ".join(["%s"] * len(spec.columns))
    pk_csv = ", ".join(spec.primary_keys)
    update_cols = [c for c in spec.columns if c not in spec.primary_keys]
    assignments = ", ".join(f"{col} = EXCLUDED.{col}" for col in update_cols)
    return (
        f"INSERT INTO {schema}.{spec.pg_table} ({cols_csv}) "
        f"VALUES ({placeholders}) "
        f"ON CONFLICT ({pk_csv}) DO UPDATE SET {assignments};"
    )


def build_staging_merge_sql(schema: str, spec: WarehouseTableSpec) -> str:
    """Generate SQL to atomically merge or swap a staging table into the target table."""
    cols_csv = ", ".join(spec.columns)
    staging_ref = f"{schema}.{spec.pg_table}__staging"
    target_ref = f"{schema}.{spec.pg_table}"
    if spec.layer == "gold":
        return (
            f"TRUNCATE TABLE {target_ref}; "
            f"INSERT INTO {target_ref} ({cols_csv}) "
            f"SELECT {cols_csv} FROM {staging_ref};"
        )
    pk_csv = ", ".join(spec.primary_keys)
    update_cols = [c for c in spec.columns if c not in spec.primary_keys]
    assignments = ", ".join(f"{col} = EXCLUDED.{col}" for col in update_cols)
    return (
        f"INSERT INTO {target_ref} ({cols_csv}) "
        f"SELECT {cols_csv} FROM {staging_ref} "
        f"ON CONFLICT ({pk_csv}) DO UPDATE SET {assignments};"
    )


def iter_dataframe_batches(
    df: DataFrame,
    columns: tuple[str, ...],
    batch_size: int = 2000,
) -> Iterator[list[tuple[Any, ...]]]:
    """Stream Spark DataFrame rows in bounded driver-memory batches via toLocalIterator."""
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    batch: list[tuple[Any, ...]] = []
    for row in df.select(*columns).toLocalIterator(prefetchPartitions=True):
        batch.append(tuple(row[col] for col in columns))
        if len(batch) >= batch_size:
            yield batch
            batch = []
    if batch:
        yield batch


def _format_csv_cell(val: Any) -> str:
    if val is None:
        return r"\N"
    if isinstance(val, bool):
        return "t" if val else "f"
    if hasattr(val, "isoformat"):
        return val.isoformat()
    return str(val)


def copy_batches_to_postgres_atomic(
    conn: psycopg.Connection,
    dw_schema: str,
    spec: WarehouseTableSpec,
    batches: Iterable[list[tuple[Any, ...]]],
    simulate_failure_after_staging: bool = False,
) -> tuple[int, int]:
    """Load batches via PostgreSQL COPY into staging, then atomically publish to target.

    If COPY or validation fails (or `simulate_failure_after_staging` triggers), the
    staging transaction rolls back and the existing target table remains untouched.
    """
    staging_table = f"{spec.pg_table}__staging"
    cols_csv = ", ".join(spec.columns)
    total_rows = 0
    batch_count = 0

    with conn.cursor() as cur:
        cur.execute(
            f"CREATE TEMP TABLE IF NOT EXISTS {staging_table} "
            f"(LIKE {dw_schema}.{spec.pg_table} INCLUDING DEFAULTS) ON COMMIT DROP;"
        )
        cur.execute(f"TRUNCATE TABLE {staging_table};")

        copy_sql = (
            f"COPY {staging_table} ({cols_csv}) FROM STDIN "
            "WITH (FORMAT csv, NULL '\\N')"
        )
        with cur.copy(copy_sql) as copy:
            for batch in batches:
                if not batch:
                    continue
                batch_count += 1
                buf = io.StringIO()
                writer = csv.writer(buf, lineterminator="\n")
                for tup in batch:
                    writer.writerow([_format_csv_cell(v) for v in tup])
                    total_rows += 1
                copy.write(buf.getvalue())

        if simulate_failure_after_staging:
            raise RuntimeError(
                f"Simulated staging failure before publishing {dw_schema}.{spec.pg_table}"
            )

        target_ref = f"{dw_schema}.{spec.pg_table}"
        if spec.layer == "gold":
            cur.execute(f"TRUNCATE TABLE {target_ref};")
            cur.execute(
                f"INSERT INTO {target_ref} ({cols_csv}) "
                f"SELECT {cols_csv} FROM {staging_table};"
            )
        else:
            pk_csv = ", ".join(spec.primary_keys)
            update_cols = [c for c in spec.columns if c not in spec.primary_keys]
            assignments = ", ".join(f"{col} = EXCLUDED.{col}" for col in update_cols)
            if "_loaded_at" in spec.ddl_columns:
                assignments += ", _loaded_at = NOW()"
            cur.execute(
                f"INSERT INTO {target_ref} ({cols_csv}) "
                f"SELECT {cols_csv} FROM {staging_table} "
                f"ON CONFLICT ({pk_csv}) DO UPDATE SET {assignments};"
            )
    conn.commit()
    return total_rows, batch_count


def _read_consistent_delta_snapshot(
    spark: SparkSession,
    delta_path: Path,
) -> tuple[DataFrame, int]:
    """Pin and read a consistent Delta snapshot version, filtering soft-deleted rows."""
    delta_tbl = DeltaTable.forPath(spark, str(delta_path))
    version = int(delta_tbl.history(1).select("version").collect()[0]["version"])
    df = spark.read.format("delta").option("versionAsOf", version).load(str(delta_path))
    if "is_deleted" in df.columns:
        df = df.filter(F.coalesce(F.col("is_deleted"), F.lit(False)) == F.lit(False))
    return df, version


def export_snowflake_parquet_snapshot(
    silver_dir: Path,
    gold_dir: Path,
    output_dir: Path,
    spark: SparkSession | None = None,
    include_optional: bool = False,
) -> dict[str, Any]:
    """Export consistent version-pinned Delta snapshots (active rows only) to Parquet for Snowflake."""
    logger = get_logger(__name__)
    owns_spark = spark is None
    session = spark or build_spark_session(app_name="SnowflakeParquetExporter", shuffle_partitions=2)
    output_dir.mkdir(parents=True, exist_ok=True)
    exported: list[dict[str, Any]] = []

    try:
        for spec in WAREHOUSE_TABLE_SPECS:
            if spec.optional and not include_optional:
                continue
            src_base = silver_dir if spec.layer == "silver" else gold_dir
            delta_path = src_base / spec.delta_name
            if not delta_path.exists():
                continue
            df, version = _read_consistent_delta_snapshot(session, delta_path)
            target_dir = output_dir / spec.pg_table
            (
                df.select(*spec.columns)
                .write.mode("overwrite")
                .parquet(str(target_dir))
            )
            row_count = session.read.parquet(str(target_dir)).count()
            exported.append(
                {
                    "table": spec.pg_table,
                    "layer": spec.layer,
                    "delta_version": version,
                    "active_rows_exported": row_count,
                    "parquet_path": str(target_dir),
                }
            )
        manifest = {
            "exported_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "tables": exported,
        }
        (output_dir / "_snapshot_manifest.json").write_text(
            json.dumps(manifest, indent=2), encoding="utf-8"
        )
        logger.info("snowflake_parquet_snapshot_exported", table_count=len(exported))
        return manifest
    finally:
        if owns_spark:
            session.stop()


def load_warehouse_tables(
    silver_dir: Path,
    gold_dir: Path,
    postgres_dsn: str | None = None,
    dw_schema: str = "analytics_dw",
    staging_export_dir: Path | None = None,
    batch_size: int = 2000,
    spark: SparkSession | None = None,
) -> list[WarehouseLoadResult]:
    """Stream Silver and Gold Delta tables in bounded batches into PostgreSQL or staging."""
    logger = get_logger(__name__)
    owns_spark = spark is None
    session = spark or build_spark_session(app_name="LakehouseWarehouseLoader")
    target_mode = "postgres_copy_atomic" if postgres_dsn else "staging_export"
    results: list[WarehouseLoadResult] = []

    try:
        conn = psycopg.connect(postgres_dsn, connect_timeout=5) if postgres_dsn else None
        try:
            if conn is not None:
                with conn.cursor() as cur:
                    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {dw_schema};")
                    for spec in WAREHOUSE_TABLE_SPECS:
                        cur.execute(
                            f"CREATE TABLE IF NOT EXISTS {dw_schema}.{spec.pg_table} "
                            f"({spec.ddl_columns});"
                        )
                conn.commit()

            for spec in WAREHOUSE_TABLE_SPECS:
                t0 = time.perf_counter()
                src_base = silver_dir if spec.layer == "silver" else gold_dir
                delta_path = src_base / spec.delta_name
                if not delta_path.exists():
                    if spec.optional:
                        continue
                    raise FileNotFoundError(f"Delta source table missing: {delta_path}")

                df, delta_version = _read_consistent_delta_snapshot(session, delta_path)
                batches_iter = iter_dataframe_batches(df, spec.columns, batch_size=batch_size)

                rows_loaded = 0
                batches_processed = 0

                if conn is not None:
                    if staging_export_dir is not None:
                        materialized = list(batches_iter)
                        rows_loaded, batches_processed = copy_batches_to_postgres_atomic(
                            conn, dw_schema, spec, materialized
                        )
                        _write_staging_jsonl(staging_export_dir, spec, materialized)
                    else:
                        rows_loaded, batches_processed = copy_batches_to_postgres_atomic(
                            conn, dw_schema, spec, batches_iter
                        )
                elif staging_export_dir is not None:
                    rows_loaded, batches_processed = _write_staging_jsonl(
                        staging_export_dir, spec, batches_iter
                    )
                else:
                    for batch in batches_iter:
                        batches_processed += 1
                        rows_loaded += len(batch)

                elapsed_ms = int((time.perf_counter() - t0) * 1000)
                res = WarehouseLoadResult(
                    table_name=f"{dw_schema}.{spec.pg_table}",
                    layer=spec.layer,
                    target_mode=target_mode,
                    rows_loaded=rows_loaded,
                    batches_processed=batches_processed,
                    delta_version=delta_version,
                    elapsed_ms=elapsed_ms,
                )
                logger.info("warehouse_table_loaded", **res.to_dict())
                results.append(res)
        finally:
            if conn is not None:
                conn.close()
    finally:
        if owns_spark:
            session.stop()

    return results


def _write_staging_jsonl(
    staging_export_dir: Path,
    spec: WarehouseTableSpec,
    batches: Iterable[list[tuple[Any, ...]]],
) -> tuple[int, int]:
    staging_export_dir.mkdir(parents=True, exist_ok=True)
    out_file = staging_export_dir / f"{spec.pg_table}.jsonl"
    tmp_file = out_file.with_suffix(".tmp")
    total_rows = 0
    batch_count = 0
    with tmp_file.open("w", encoding="utf-8") as handle:
        for batch in batches:
            if not batch:
                continue
            batch_count += 1
            for tup in batch:
                payload = {
                    col: (
                        val.isoformat()
                        if hasattr(val, "isoformat")
                        else str(val)
                        if val is not None and not isinstance(val, (int, float, bool, str))
                        else val
                    )
                    for col, val in zip(spec.columns, tup, strict=True)
                }
                handle.write(json.dumps(payload) + "\n")
                total_rows += 1
    tmp_file.replace(out_file)
    return total_rows, batch_count


def main() -> None:
    parser = argparse.ArgumentParser(description="Load Delta Lake tables into PostgreSQL warehouse.")
    parser.add_argument("--silver-dir", type=Path, default=None)
    parser.add_argument("--gold-dir", type=Path, default=None)
    parser.add_argument(
        "--target",
        choices=("postgres", "staging", "snowflake-parquet"),
        default="postgres",
        help="Target mode: PostgreSQL COPY atomic load, local JSONL staging, or Snowflake Parquet.",
    )
    parser.add_argument(
        "--staging-dir",
        type=Path,
        default=Path("data/warehouse_staging"),
        help="Optional local staging export directory.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=2000,
        help="Bounded driver batch size for toLocalIterator streaming.",
    )
    args = parser.parse_args()

    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)

    silver_dir = args.silver_dir or settings.silver_dir
    gold_dir = args.gold_dir or settings.gold_dir

    if args.target == "snowflake-parquet":
        manifest = export_snowflake_parquet_snapshot(
            silver_dir=silver_dir,
            gold_dir=gold_dir,
            output_dir=args.staging_dir,
        )
        print(json.dumps(manifest, indent=2))
        return

    results = load_warehouse_tables(
        silver_dir=silver_dir,
        gold_dir=gold_dir,
        postgres_dsn=settings.postgres_dsn if args.target == "postgres" else None,
        dw_schema=settings.postgres_dw_schema,
        staging_export_dir=args.staging_dir if args.target == "staging" else None,
        batch_size=args.batch_size,
    )
    print(json.dumps([r.to_dict() for r in results], indent=2))


if __name__ == "__main__":
    main()
