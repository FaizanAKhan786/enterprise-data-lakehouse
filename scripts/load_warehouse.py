"""Load curated Silver and Gold Delta tables into PostgreSQL `analytics_dw`."""

from __future__ import annotations

import argparse
import json
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import psycopg
from pyspark.sql import SparkSession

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


WAREHOUSE_TABLE_SPECS: tuple[WarehouseTableSpec, ...] = (
    WarehouseTableSpec(
        layer="silver",
        delta_name="customers",
        pg_table="stg_customers",
        primary_keys=("customer_id",),
        columns=(
            "customer_id",
            "email",
            "first_name",
            "last_name",
            "country",
            "city",
            "segment",
            "signup_date",
            "is_active",
            "created_at",
            "updated_at",
        ),
        ddl_columns="""
            customer_id VARCHAR(64) PRIMARY KEY,
            email VARCHAR(255) NOT NULL,
            first_name VARCHAR(100) NOT NULL,
            last_name VARCHAR(100) NOT NULL,
            country VARCHAR(16) NOT NULL,
            city VARCHAR(100) NOT NULL,
            segment VARCHAR(50) NOT NULL,
            signup_date DATE NOT NULL,
            is_active BOOLEAN NOT NULL,
            created_at TIMESTAMPTZ NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL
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
            unit_price NUMERIC(12, 2) NOT NULL,
            cost_price NUMERIC(12, 2) NOT NULL,
            unit_margin NUMERIC(12, 2) NOT NULL,
            currency CHAR(3) NOT NULL,
            is_active BOOLEAN NOT NULL,
            created_at TIMESTAMPTZ NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL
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
            "order_status",
            "order_channel",
            "currency",
            "subtotal_amount",
            "discount_amount",
            "tax_amount",
            "total_amount",
            "shipping_country",
            "order_timestamp",
            "order_date",
            "updated_at",
        ),
        ddl_columns="""
            order_id VARCHAR(64) PRIMARY KEY,
            customer_id VARCHAR(64) NOT NULL,
            order_status VARCHAR(32) NOT NULL,
            order_channel VARCHAR(32) NOT NULL,
            currency CHAR(3) NOT NULL,
            subtotal_amount NUMERIC(12, 2) NOT NULL,
            discount_amount NUMERIC(12, 2) NOT NULL,
            tax_amount NUMERIC(12, 2) NOT NULL,
            total_amount NUMERIC(12, 2) NOT NULL,
            shipping_country VARCHAR(16) NOT NULL,
            order_timestamp TIMESTAMPTZ NOT NULL,
            order_date DATE NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL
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
            updated_at TIMESTAMPTZ NOT NULL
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
            updated_at TIMESTAMPTZ NOT NULL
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
)


@dataclass(frozen=True)
class WarehouseLoadResult:
    """Telemetry for a single table warehouse load."""

    table_name: str
    layer: str
    target_mode: str
    rows_loaded: int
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


def load_warehouse_tables(
    silver_dir: Path,
    gold_dir: Path,
    postgres_dsn: str | None = None,
    dw_schema: str = "analytics_dw",
    staging_export_dir: Path | None = None,
    spark: SparkSession | None = None,
) -> list[WarehouseLoadResult]:
    """Load Silver and Gold Delta tables into PostgreSQL `analytics_dw` or staging export."""
    logger = get_logger(__name__)
    owns_spark = spark is None
    session = spark or build_spark_session(app_name="LakehouseWarehouseLoader")
    target_mode = "postgres" if postgres_dsn else "staging_export"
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
                    raise FileNotFoundError(f"Delta source table missing: {delta_path}")

                df = session.read.format("delta").load(str(delta_path)).select(*spec.columns)
                rows = [tuple(row[col] for col in spec.columns) for row in df.collect()]

                if conn is not None:
                    upsert_sql = build_upsert_sql(dw_schema, spec)
                    with conn.cursor() as cur:
                        if spec.layer == "gold":
                            cur.execute(f"TRUNCATE TABLE {dw_schema}.{spec.pg_table};")
                        if rows:
                            cur.executemany(upsert_sql, rows)
                    conn.commit()

                if staging_export_dir is not None:
                    staging_export_dir.mkdir(parents=True, exist_ok=True)
                    out_file = staging_export_dir / f"{spec.pg_table}.jsonl"
                    with out_file.open("w", encoding="utf-8") as handle:
                        for tup in rows:
                            payload = {
                                col: (val.isoformat() if hasattr(val, "isoformat") else str(val)
                                      if val is not None and not isinstance(val, (int, float, bool, str))
                                      else val)
                                for col, val in zip(spec.columns, tup, strict=True)
                            }
                            handle.write(json.dumps(payload) + "\n")

                elapsed_ms = int((time.perf_counter() - t0) * 1000)
                res = WarehouseLoadResult(
                    table_name=f"{dw_schema}.{spec.pg_table}",
                    layer=spec.layer,
                    target_mode=target_mode,
                    rows_loaded=len(rows),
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


def main() -> None:
    parser = argparse.ArgumentParser(description="Load Delta Lake tables into PostgreSQL warehouse.")
    parser.add_argument("--silver-dir", type=Path, default=None)
    parser.add_argument("--gold-dir", type=Path, default=None)
    parser.add_argument(
        "--target",
        choices=("postgres", "staging"),
        default="postgres",
        help="Target mode: load into PostgreSQL or export warehouse staging JSONL.",
    )
    parser.add_argument(
        "--staging-dir",
        type=Path,
        default=Path("data/warehouse_staging"),
        help="Optional local staging export directory.",
    )
    args = parser.parse_args()

    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)

    results = load_warehouse_tables(
        silver_dir=args.silver_dir or settings.silver_dir,
        gold_dir=args.gold_dir or settings.gold_dir,
        postgres_dsn=settings.postgres_dsn if args.target == "postgres" else None,
        dw_schema=settings.postgres_dw_schema,
        staging_export_dir=args.staging_dir if args.target == "staging" else None,
    )
    print(json.dumps([r.to_dict() for r in results], indent=2))


if __name__ == "__main__":
    main()
