"""Deterministic synthetic retail/e-commerce dataset generator.

Generates realistic multi-entity datasets (`customers`, `products`, `orders`,
`order_items`, `payments`, `events`) with referential integrity, exact decimal
currency precision, and reproducible seeded output. Supports both quick demo
scale (~10K total records) and benchmark scale (1M+ total records).
"""

from __future__ import annotations

import argparse
import csv
import json
import random
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

import psycopg

from config import configure_logging, get_logger, get_settings

FIRST_NAMES = (
    "Aisha",
    "Omar",
    "Layla",
    "Tariq",
    "Nadia",
    "Zaid",
    "Maya",
    "Karim",
    "Hana",
    "Rami",
    "Elena",
    "Lucas",
    "Priya",
    "Daniel",
    "Sofia",
    "Noah",
)
LAST_NAMES = (
    "Al-Mansoor",
    "Khan",
    "Hassan",
    "Patel",
    "Silva",
    "Chen",
    "Miller",
    "Al-Thani",
    "Rahman",
    "Fernandez",
    "Kim",
    "Weber",
)
COUNTRIES_AND_CITIES: tuple[tuple[str, str], ...] = (
    ("QA", "Doha"),
    ("AE", "Dubai"),
    ("SA", "Riyadh"),
    ("US", "Austin"),
    ("GB", "London"),
    ("DE", "Berlin"),
    ("SG", "Singapore"),
    ("IN", "Bengaluru"),
)
SEGMENTS = ("consumer", "smb", "enterprise", "vip")
CATEGORIES: tuple[tuple[str, str, str, Decimal, Decimal], ...] = (
    ("Electronics", "Audio", "SoundWave", Decimal("49.00"), Decimal("299.00")),
    ("Electronics", "Accessories", "VoltCore", Decimal("15.00"), Decimal("89.00")),
    ("Home & Kitchen", "Appliances", "BrewCraft", Decimal("39.00"), Decimal("249.00")),
    ("Apparel", "Outerwear", "NorthPeak", Decimal("45.00"), Decimal("199.00")),
    ("Office", "Ergonomics", "DeskFlow", Decimal("29.00"), Decimal("349.00")),
    ("Sports", "Fitness", "PulseGear", Decimal("19.00"), Decimal("149.00")),
)
ORDER_CHANNELS = ("web", "mobile_ios", "mobile_android", "b2b_portal")
ORDER_STATUSES = ("completed", "completed", "completed", "shipped", "processing", "cancelled")
PAYMENT_METHODS = ("card", "apple_pay", "bank_transfer", "wallet")
EVENT_TYPES = ("page_view", "product_view", "add_to_cart", "checkout_started", "purchase")
DEVICE_TYPES = ("desktop", "mobile", "tablet")

TWO_PLACES = Decimal("0.01")
ANCHOR_START = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)
ANCHOR_DAYS = 300


@dataclass(frozen=True)
class ScalePlan:
    """Entity counts computed from the requested target total record scale."""

    customers: int
    products: int
    orders: int
    events: int

    @classmethod
    def from_total_scale(cls, total_scale: int) -> ScalePlan:
        if total_scale < 100:
            raise ValueError("total_scale must be at least 100")
        customers = max(20, int(total_scale * 0.09))
        products = max(15, min(5000, int(total_scale * 0.02)))
        orders = max(40, int(total_scale * 0.20))
        # Each order averages ~1.8 order_items and ~1.03 payments (~2.83x orders)
        # Remaining records allocated to events so total >= total_scale.
        estimated_core = customers + products + orders + int(orders * 2.8)
        events = max(40, total_scale - estimated_core, int(total_scale * 0.22))
        return cls(customers=customers, products=products, orders=orders, events=events)


def _quantize(value: Decimal) -> Decimal:
    return value.quantize(TWO_PLACES, rounding=ROUND_HALF_UP)


def _deterministic_uuid(rng: random.Random) -> str:
    return str(UUID(int=rng.getrandbits(128), version=4))


def generate_dataset(
    output_dir: Path,
    total_scale: int = 10000,
    seed: int = 42,
    postgres_dsn: str | None = None,
    postgres_order_limit: int | None = None,
) -> dict[str, Any]:
    """Generate deterministic synthetic retail files and optionally seed PostgreSQL."""
    logger = get_logger(__name__)
    rng = random.Random(seed)
    plan = ScalePlan.from_total_scale(total_scale)
    output_dir.mkdir(parents=True, exist_ok=True)

    logger.info(
        "dataset_generation_started",
        output_dir=str(output_dir),
        seed=seed,
        total_scale=total_scale,
        plan={
            "customers": plan.customers,
            "products": plan.products,
            "orders": plan.orders,
            "events": plan.events,
        },
    )

    customer_ids: list[str] = []
    customer_countries: dict[str, str] = {}
    customers_rows: list[tuple[Any, ...]] = []

    customers_path = output_dir / "customers.csv"
    with customers_path.open("w", newline="", encoding="utf-8") as f_cust:
        writer = csv.writer(f_cust)
        writer.writerow(
            [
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
            ]
        )
        for idx in range(plan.customers):
            cid = _deterministic_uuid(rng)
            first = rng.choice(FIRST_NAMES)
            last = rng.choice(LAST_NAMES)
            country, city = rng.choice(COUNTRIES_AND_CITIES)
            segment = rng.choice(SEGMENTS)
            created_at = ANCHOR_START + timedelta(
                days=rng.randint(0, 180),
                seconds=rng.randint(0, 86399),
            )
            updated_at = created_at + timedelta(hours=rng.randint(0, 720))
            signup_dt: date = created_at.date()
            is_active = rng.random() > 0.04
            email = f"{first.lower()}.{last.lower().replace('-', '')}.{idx}@synthetic-retail.example"
            row = (
                cid,
                email,
                first,
                last,
                country,
                city,
                segment,
                signup_dt.isoformat(),
                is_active,
                created_at.isoformat(),
                updated_at.isoformat(),
            )
            writer.writerow(row)
            customer_ids.append(cid)
            customer_countries[cid] = country
            if postgres_dsn is not None:
                customers_rows.append(
                    (
                        cid,
                        email,
                        first,
                        last,
                        country,
                        city,
                        segment,
                        signup_dt,
                        is_active,
                        created_at,
                        updated_at,
                    )
                )

    product_ids: list[str] = []
    product_prices: dict[str, Decimal] = {}
    products_rows: list[tuple[Any, ...]] = []

    products_path = output_dir / "products.csv"
    with products_path.open("w", newline="", encoding="utf-8") as f_prod:
        writer = csv.writer(f_prod)
        writer.writerow(
            [
                "product_id",
                "sku",
                "product_name",
                "category",
                "subcategory",
                "brand",
                "unit_price",
                "cost_price",
                "currency",
                "is_active",
                "created_at",
                "updated_at",
            ]
        )
        for idx in range(plan.products):
            pid = _deterministic_uuid(rng)
            category, subcategory, brand, min_p, max_p = rng.choice(CATEGORIES)
            price_span = float(max_p - min_p)
            unit_price = _quantize(min_p + Decimal(str(round(rng.random() * price_span, 2))))
            margin_ratio = Decimal(str(round(rng.uniform(0.45, 0.72), 2)))
            cost_price = _quantize(unit_price * margin_ratio)
            created_at = ANCHOR_START + timedelta(days=rng.randint(0, 30))
            updated_at = created_at + timedelta(days=rng.randint(0, 60))
            sku = f"SKU-{category[:3].upper()}-{idx + 1:05d}"
            product_name = f"{brand} {subcategory} Model {idx + 1}"
            is_active = rng.random() > 0.03
            writer.writerow(
                [
                    pid,
                    sku,
                    product_name,
                    category,
                    subcategory,
                    brand,
                    f"{unit_price:.2f}",
                    f"{cost_price:.2f}",
                    "USD",
                    is_active,
                    created_at.isoformat(),
                    updated_at.isoformat(),
                ]
            )
            product_ids.append(pid)
            product_prices[pid] = unit_price
            if postgres_dsn is not None:
                products_rows.append(
                    (
                        pid,
                        sku,
                        product_name,
                        category,
                        subcategory,
                        brand,
                        unit_price,
                        cost_price,
                        "USD",
                        is_active,
                        created_at,
                        updated_at,
                    )
                )

    orders_path = output_dir / "orders.csv"
    order_items_path = output_dir / "order_items.csv"
    payments_path = output_dir / "payments.jsonl"
    events_path = output_dir / "events.jsonl"

    orders_rows: list[tuple[Any, ...]] = []
    order_items_rows: list[tuple[Any, ...]] = []
    payments_rows: list[tuple[Any, ...]] = []
    events_rows: list[tuple[Any, ...]] = []

    order_item_count = 0
    payment_count = 0

    pg_order_cap = postgres_order_limit if postgres_order_limit is not None else plan.orders

    with (
        orders_path.open("w", newline="", encoding="utf-8") as f_ord,
        order_items_path.open("w", newline="", encoding="utf-8") as f_oi,
        payments_path.open("w", encoding="utf-8") as f_pay,
    ):
        ord_writer = csv.writer(f_ord)
        oi_writer = csv.writer(f_oi)

        ord_writer.writerow(
            [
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
                "updated_at",
            ]
        )
        oi_writer.writerow(
            [
                "order_item_id",
                "order_id",
                "product_id",
                "quantity",
                "unit_price",
                "discount_amount",
                "line_total",
                "created_at",
                "updated_at",
            ]
        )

        for o_idx in range(plan.orders):
            oid = _deterministic_uuid(rng)
            cid = rng.choice(customer_ids)
            status = rng.choice(ORDER_STATUSES)
            channel = rng.choice(ORDER_CHANNELS)
            shipping_country = customer_countries[cid]
            order_ts = ANCHOR_START + timedelta(
                days=rng.randint(30, ANCHOR_DAYS),
                seconds=rng.randint(0, 86399),
            )
            # Simulate realistic order updates and occasional late-arriving changes
            late_hours = rng.randint(1, 72) if rng.random() < 0.15 else rng.randint(0, 4)
            updated_at = order_ts + timedelta(hours=late_hours)

            num_items = rng.choices([1, 2, 3], weights=[0.50, 0.35, 0.15], k=1)[0]
            subtotal = Decimal("0.00")
            discount_sum = Decimal("0.00")
            collect_pg = postgres_dsn is not None and o_idx < pg_order_cap

            for _ in range(num_items):
                oi_id = _deterministic_uuid(rng)
                pid = rng.choice(product_ids)
                qty = rng.randint(1, 4)
                u_price = product_prices[pid]
                gross = _quantize(u_price * qty)
                item_discount = (
                    _quantize(gross * Decimal("0.10")) if rng.random() < 0.2 else Decimal("0.00")
                )
                line_total = _quantize(gross - item_discount)
                subtotal += gross
                discount_sum += item_discount
                order_item_count += 1

                oi_writer.writerow(
                    [
                        oi_id,
                        oid,
                        pid,
                        qty,
                        f"{u_price:.2f}",
                        f"{item_discount:.2f}",
                        f"{line_total:.2f}",
                        order_ts.isoformat(),
                        updated_at.isoformat(),
                    ]
                )
                if collect_pg:
                    order_items_rows.append(
                        (
                            oi_id,
                            oid,
                            pid,
                            qty,
                            u_price,
                            item_discount,
                            line_total,
                            order_ts,
                            updated_at,
                        )
                    )

            taxable = max(Decimal("0.00"), subtotal - discount_sum)
            tax_amount = _quantize(taxable * Decimal("0.05"))
            total_amount = _quantize(taxable + tax_amount)

            ord_writer.writerow(
                [
                    oid,
                    cid,
                    status,
                    channel,
                    "USD",
                    f"{subtotal:.2f}",
                    f"{discount_sum:.2f}",
                    f"{tax_amount:.2f}",
                    f"{total_amount:.2f}",
                    shipping_country,
                    order_ts.isoformat(),
                    updated_at.isoformat(),
                ]
            )
            if collect_pg:
                orders_rows.append(
                    (
                        oid,
                        cid,
                        status,
                        channel,
                        "USD",
                        subtotal,
                        discount_sum,
                        tax_amount,
                        total_amount,
                        shipping_country,
                        order_ts,
                        updated_at,
                    )
                )

            # Generate 1 payment (plus occasional failed retry before success)
            attempts = 2 if rng.random() < 0.03 else 1
            for attempt_idx in range(attempts):
                pay_id = _deterministic_uuid(rng)
                method = rng.choice(PAYMENT_METHODS)
                if attempts == 2 and attempt_idx == 0:
                    pay_status = "failed"
                    paid_at = None
                    pay_updated = order_ts + timedelta(minutes=2)
                elif status == "cancelled":
                    pay_status = "refunded"
                    paid_at = order_ts + timedelta(minutes=5)
                    pay_updated = updated_at
                else:
                    pay_status = "captured"
                    paid_at = order_ts + timedelta(minutes=3)
                    pay_updated = paid_at

                tx_ref = f"TXN-{o_idx + 1:07d}-{attempt_idx + 1}"
                payment_record = {
                    "payment_id": pay_id,
                    "order_id": oid,
                    "payment_method": method,
                    "payment_status": pay_status,
                    "amount": f"{total_amount:.2f}",
                    "currency": "USD",
                    "transaction_ref": tx_ref,
                    "paid_at": paid_at.isoformat() if paid_at else None,
                    "updated_at": pay_updated.isoformat(),
                }
                f_pay.write(json.dumps(payment_record) + "\n")
                payment_count += 1
                if collect_pg:
                    payments_rows.append(
                        (
                            pay_id,
                            oid,
                            method,
                            pay_status,
                            total_amount,
                            "USD",
                            tx_ref,
                            paid_at,
                            pay_updated,
                        )
                    )

    with events_path.open("w", encoding="utf-8") as f_evt:
        for e_idx in range(plan.events):
            eid = _deterministic_uuid(rng)
            cid = rng.choice(customer_ids) if rng.random() > 0.08 else None
            pid = rng.choice(product_ids) if rng.random() > 0.15 else None
            evt_type = rng.choice(EVENT_TYPES)
            device = rng.choice(DEVICE_TYPES)
            evt_ts = ANCHOR_START + timedelta(
                days=rng.randint(30, ANCHOR_DAYS),
                seconds=rng.randint(0, 86399),
            )
            session_id = f"sess-{e_idx // 4 + 1:07d}"
            page_url = f"/products/{pid}" if pid else "/home"
            event_record = {
                "event_id": eid,
                "customer_id": cid,
                "session_id": session_id,
                "event_type": evt_type,
                "product_id": pid,
                "page_url": page_url,
                "device_type": device,
                "event_timestamp": evt_ts.isoformat(),
            }
            f_evt.write(json.dumps(event_record) + "\n")
            if postgres_dsn is not None and e_idx < pg_order_cap * 2:
                events_rows.append(
                    (eid, cid, session_id, evt_type, pid, page_url, device, evt_ts)
                )

    counts = {
        "customers": plan.customers,
        "products": plan.products,
        "orders": plan.orders,
        "order_items": order_item_count,
        "payments": payment_count,
        "events": plan.events,
    }
    counts["total_records"] = sum(counts.values())

    manifest = {
        "synthetic_data": True,
        "disclaimer": (
            "Deterministically generated synthetic retail/e-commerce dataset for engineering "
            "demonstration and benchmarking; not real company data."
        ),
        "seed": seed,
        "requested_scale": total_scale,
        "counts": counts,
        "files": {
            "customers": "customers.csv",
            "products": "products.csv",
            "orders": "orders.csv",
            "order_items": "order_items.csv",
            "payments": "payments.jsonl",
            "events": "events.jsonl",
        },
    }
    (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    if postgres_dsn is not None:
        _seed_postgres(
            postgres_dsn=postgres_dsn,
            customers_rows=customers_rows,
            products_rows=products_rows,
            orders_rows=orders_rows,
            order_items_rows=order_items_rows,
            payments_rows=payments_rows,
            events_rows=events_rows,
        )

    logger.info("dataset_generation_complete", counts=counts, output_dir=str(output_dir))
    return manifest


def _seed_postgres(
    postgres_dsn: str,
    customers_rows: list[tuple[Any, ...]],
    products_rows: list[tuple[Any, ...]],
    orders_rows: list[tuple[Any, ...]],
    order_items_rows: list[tuple[Any, ...]],
    payments_rows: list[tuple[Any, ...]],
    events_rows: list[tuple[Any, ...]],
) -> None:
    """Idempotently upsert generated rows into raw_src PostgreSQL tables."""
    logger = get_logger(__name__)
    with psycopg.connect(postgres_dsn) as conn:
        with conn.cursor() as cur:
            cur.executemany(
                """
                INSERT INTO raw_src.customers (
                    customer_id, email, first_name, last_name, country, city,
                    segment, signup_date, is_active, created_at, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (customer_id) DO UPDATE SET
                    email = EXCLUDED.email,
                    first_name = EXCLUDED.first_name,
                    last_name = EXCLUDED.last_name,
                    country = EXCLUDED.country,
                    city = EXCLUDED.city,
                    segment = EXCLUDED.segment,
                    is_active = EXCLUDED.is_active,
                    updated_at = EXCLUDED.updated_at;
                """,
                customers_rows,
            )
            cur.executemany(
                """
                INSERT INTO raw_src.products (
                    product_id, sku, product_name, category, subcategory, brand,
                    unit_price, cost_price, currency, is_active, created_at, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (product_id) DO UPDATE SET
                    product_name = EXCLUDED.product_name,
                    unit_price = EXCLUDED.unit_price,
                    cost_price = EXCLUDED.cost_price,
                    is_active = EXCLUDED.is_active,
                    updated_at = EXCLUDED.updated_at;
                """,
                products_rows,
            )
            cur.executemany(
                """
                INSERT INTO raw_src.orders (
                    order_id, customer_id, order_status, order_channel, currency,
                    subtotal_amount, discount_amount, tax_amount, total_amount,
                    shipping_country, order_timestamp, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (order_id) DO UPDATE SET
                    order_status = EXCLUDED.order_status,
                    subtotal_amount = EXCLUDED.subtotal_amount,
                    discount_amount = EXCLUDED.discount_amount,
                    tax_amount = EXCLUDED.tax_amount,
                    total_amount = EXCLUDED.total_amount,
                    updated_at = EXCLUDED.updated_at;
                """,
                orders_rows,
            )
            cur.executemany(
                """
                INSERT INTO raw_src.order_items (
                    order_item_id, order_id, product_id, quantity, unit_price,
                    discount_amount, line_total, created_at, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (order_item_id) DO UPDATE SET
                    quantity = EXCLUDED.quantity,
                    unit_price = EXCLUDED.unit_price,
                    discount_amount = EXCLUDED.discount_amount,
                    line_total = EXCLUDED.line_total,
                    updated_at = EXCLUDED.updated_at;
                """,
                order_items_rows,
            )
            cur.executemany(
                """
                INSERT INTO raw_src.payments (
                    payment_id, order_id, payment_method, payment_status, amount,
                    currency, transaction_ref, paid_at, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (payment_id) DO UPDATE SET
                    payment_status = EXCLUDED.payment_status,
                    amount = EXCLUDED.amount,
                    paid_at = EXCLUDED.paid_at,
                    updated_at = EXCLUDED.updated_at;
                """,
                payments_rows,
            )
            cur.executemany(
                """
                INSERT INTO raw_src.events (
                    event_id, customer_id, session_id, event_type, product_id,
                    page_url, device_type, event_timestamp
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (event_id) DO NOTHING;
                """,
                events_rows,
            )
        conn.commit()
    logger.info(
        "postgres_seed_complete",
        customers=len(customers_rows),
        products=len(products_rows),
        orders=len(orders_rows),
        order_items=len(order_items_rows),
        payments=len(payments_rows),
        events=len(events_rows),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate deterministic synthetic retail dataset.")
    parser.add_argument(
        "--scale",
        type=int,
        default=10000,
        help="Target total records across entities (e.g., 10000 for demo, 1000000 for benchmark).",
    )
    parser.add_argument("--seed", type=int, default=42, help="Random seed for determinism.")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/raw"),
        help="Directory to write generated CSV/JSONL files.",
    )
    parser.add_argument(
        "--seed-postgres",
        action="store_true",
        help="Also upsert generated records into PostgreSQL raw_src tables.",
    )
    parser.add_argument(
        "--pg-order-limit",
        type=int,
        default=None,
        help="Optional cap on number of orders loaded into PostgreSQL during seeding.",
    )
    args = parser.parse_args()

    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)

    dsn = settings.postgres_dsn if args.seed_postgres else None
    generate_dataset(
        output_dir=args.output_dir,
        total_scale=args.scale,
        seed=args.seed,
        postgres_dsn=dsn,
        postgres_order_limit=args.pg_order_limit,
    )


if __name__ == "__main__":
    main()
