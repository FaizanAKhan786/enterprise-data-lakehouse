"""CLI entrypoint to generate deterministic synthetic retail datasets and optionally seed Postgres."""

from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path

from sqlalchemy import create_engine, text

from config.settings import get_settings
from ingestion.data_generator import generate_retail_dataset

LOAD_ORDER = ["customers", "products", "orders", "order_items", "payments", "events"]

UPSERT_SQL: dict[str, str] = {
    "customers": """
        INSERT INTO source_oltp.customers
            (customer_id, email, full_name, country, city, segment, signup_ts, updated_at)
        VALUES
            (:customer_id, :email, :full_name, :country, :city, :segment, :signup_ts, :updated_at)
        ON CONFLICT (customer_id) DO UPDATE SET
            email = EXCLUDED.email,
            full_name = EXCLUDED.full_name,
            country = EXCLUDED.country,
            city = EXCLUDED.city,
            segment = EXCLUDED.segment,
            updated_at = EXCLUDED.updated_at;
    """,
    "products": """
        INSERT INTO source_oltp.products
            (product_id, sku, product_name, category, unit_price, cost_price, is_active, created_at, updated_at)
        VALUES
            (:product_id, :sku, :product_name, :category, :unit_price, :cost_price, :is_active, :created_at, :updated_at)
        ON CONFLICT (product_id) DO UPDATE SET
            product_name = EXCLUDED.product_name,
            category = EXCLUDED.category,
            unit_price = EXCLUDED.unit_price,
            cost_price = EXCLUDED.cost_price,
            is_active = EXCLUDED.is_active,
            updated_at = EXCLUDED.updated_at;
    """,
    "orders": """
        INSERT INTO source_oltp.orders
            (order_id, customer_id, order_status, currency, subtotal_amount, discount_amount, tax_amount, total_amount, order_ts, updated_at)
        VALUES
            (:order_id, :customer_id, :order_status, :currency, :subtotal_amount, :discount_amount, :tax_amount, :total_amount, :order_ts, :updated_at)
        ON CONFLICT (order_id) DO UPDATE SET
            order_status = EXCLUDED.order_status,
            subtotal_amount = EXCLUDED.subtotal_amount,
            discount_amount = EXCLUDED.discount_amount,
            tax_amount = EXCLUDED.tax_amount,
            total_amount = EXCLUDED.total_amount,
            updated_at = EXCLUDED.updated_at;
    """,
    "order_items": """
        INSERT INTO source_oltp.order_items
            (order_item_id, order_id, product_id, quantity, unit_price, line_total, updated_at)
        VALUES
            (:order_item_id, :order_id, :product_id, :quantity, :unit_price, :line_total, :updated_at)
        ON CONFLICT (order_item_id) DO UPDATE SET
            quantity = EXCLUDED.quantity,
            unit_price = EXCLUDED.unit_price,
            line_total = EXCLUDED.line_total,
            updated_at = EXCLUDED.updated_at;
    """,
    "payments": """
        INSERT INTO source_oltp.payments
            (payment_id, order_id, payment_method, payment_status, amount, currency, paid_at, updated_at)
        VALUES
            (:payment_id, :order_id, :payment_method, :payment_status, :amount, :currency, NULLIF(:paid_at, '')::timestamptz, :updated_at)
        ON CONFLICT (payment_id) DO UPDATE SET
            payment_status = EXCLUDED.payment_status,
            amount = EXCLUDED.amount,
            paid_at = EXCLUDED.paid_at,
            updated_at = EXCLUDED.updated_at;
    """,
    "events": """
        INSERT INTO source_oltp.events
            (event_id, customer_id, session_id, event_type, product_id, event_ts, ingest_ts, device_type, country)
        VALUES
            (:event_id, :customer_id, :session_id, :event_type, :product_id, :event_ts, :ingest_ts, :device_type, :country)
        ON CONFLICT (event_id) DO NOTHING;
    """,
}


def seed_postgres_from_dir(data_dir: Path, dsn: str, chunk_size: int = 1000) -> dict[str, int]:
    """Load generated CSV files into PostgreSQL source_oltp tables idempotently."""
    engine = create_engine(dsn)
    loaded: dict[str, int] = {}
    with engine.begin() as conn:
        for entity in LOAD_ORDER:
            csv_path = data_dir / f"{entity}.csv"
            if not csv_path.exists():
                continue
            stmt = text(UPSERT_SQL[entity])
            batch: list[dict[str, object]] = []
            count = 0
            with csv_path.open("r", encoding="utf-8") as fh:
                reader = csv.DictReader(fh)
                for row in reader:
                    if "is_active" in row:
                        row["is_active"] = str(row["is_active"]).lower() == "true"
                    batch.append(row)
                    if len(batch) >= chunk_size:
                        conn.execute(stmt, batch)
                        count += len(batch)
                        batch.clear()
                if batch:
                    conn.execute(stmt, batch)
                    count += len(batch)
            loaded[entity] = count
    return loaded


def main() -> None:
    settings = get_settings()
    parser = argparse.ArgumentParser(description="Generate synthetic retail lakehouse datasets.")
    parser.add_argument("--scale", choices=["demo", "benchmark"], default=settings.dataset_scale)
    parser.add_argument("--seed", type=int, default=settings.dataset_seed)
    parser.add_argument("--output-dir", type=Path, default=settings.sample_data_path)
    parser.add_argument("--seed-postgres", action="store_true", help="Also upsert records into Postgres source_oltp.")
    args = parser.parse_args()

    counts = generate_retail_dataset(output_dir=args.output_dir, scale=args.scale, seed=args.seed)
    result: dict[str, object] = {"generated": counts, "total_generated": sum(counts.values())}

    if args.seed_postgres:
        loaded = seed_postgres_from_dir(args.output_dir, settings.postgres_dsn)
        result["postgres_seeded"] = loaded

    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
