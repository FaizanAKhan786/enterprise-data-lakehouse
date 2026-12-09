"""Deterministic synthetic retail/e-commerce dataset generator.

NOTE: All generated records are 100% synthetic and generated deterministically
from a seeded PRNG for reproducible engineering and benchmarking. They do not
represent real customer or company data.
"""

from __future__ import annotations

import csv
import json
import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Literal

ScaleMode = Literal["demo", "benchmark"]

COUNTRIES = [
    ("Qatar", "Doha"),
    ("United Arab Emirates", "Dubai"),
    ("Saudi Arabia", "Riyadh"),
    ("United Kingdom", "London"),
    ("United States", "Austin"),
    ("Germany", "Berlin"),
    ("Singapore", "Singapore"),
]

SEGMENTS = ["consumer", "corporate", "vip"]
SEGMENT_WEIGHTS = [0.72, 0.20, 0.08]

CATEGORIES = [
    ("Electronics", (45.0, 1200.0)),
    ("Home & Kitchen", (18.0, 350.0)),
    ("Apparel", (15.0, 220.0)),
    ("Sports & Outdoors", (20.0, 480.0)),
    ("Office Supplies", (8.0, 190.0)),
    ("Beauty & Personal Care", (12.0, 160.0)),
]

ORDER_STATUSES = ["delivered", "shipped", "confirmed", "pending", "cancelled", "refunded"]
ORDER_STATUS_WEIGHTS = [0.64, 0.14, 0.09, 0.05, 0.05, 0.03]

PAYMENT_METHODS = ["card", "apple_pay", "bank_transfer", "cod"]
PAYMENT_WEIGHTS = [0.60, 0.22, 0.10, 0.08]

EVENT_TYPES = ["page_view", "search", "add_to_cart", "checkout_started", "purchase"]
EVENT_WEIGHTS = [0.48, 0.22, 0.16, 0.08, 0.06]

DEVICES = ["web", "ios", "android"]
DEVICE_WEIGHTS = [0.45, 0.32, 0.23]

FIRST_NAMES = [
    "Amina", "Tariq", "Layla", "Omar", "Nadia", "Yusuf", "Sara", "Kareem",
    "Elena", "Daniel", "Priya", "Liam", "Hana", "Zayd", "Maya", "Noah",
]
LAST_NAMES = [
    "Al-Mansoor", "Khan", "Hassan", "Patel", "Smith", "Muller", "Tan", "Al-Thani",
    "Ibrahim", "Garcia", "Chen", "Wilson", "Al-Harbi", "Farooq", "Bennett", "Nasser",
]


@dataclass(frozen=True)
class DatasetScaleConfig:
    """Record count targets per scale preset."""

    customers: int
    products: int
    orders: int
    events: int


SCALE_PRESETS: dict[ScaleMode, DatasetScaleConfig] = {
    # Demo produces ~14,000+ total records across all 6 entities in < 1 second
    "demo": DatasetScaleConfig(customers=1200, products=300, orders=2500, events=3500),
    # Benchmark produces ~1.3M+ total records across all 6 entities
    "benchmark": DatasetScaleConfig(customers=50000, products=2000, orders=250000, events=350000),
}


def _money(value: float) -> str:
    """Format a float to exact 2-decimal currency string."""
    return f"{Decimal(str(round(value, 2))):.2f}"


def _iso(dt: datetime) -> str:
    return dt.astimezone(UTC).isoformat().replace("+00:00", "Z")


def generate_retail_dataset(
    output_dir: Path,
    scale: ScaleMode = "demo",
    seed: int = 42,
    anchor_time: datetime | None = None,
) -> dict[str, int]:
    """Generate deterministic synthetic retail datasets as CSV and JSONL files.

    Returns a dictionary mapping entity name to generated record count.
    """
    if scale not in SCALE_PRESETS:
        raise ValueError(f"Unsupported scale '{scale}'. Expected one of {list(SCALE_PRESETS)}")

    cfg = SCALE_PRESETS[scale]
    rng = random.Random(seed)
    base_time = anchor_time or datetime(2026, 12, 1, 9, 0, 0, tzinfo=UTC)

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    counts: dict[str, int] = {}

    # 1. Customers
    customers: list[dict[str, str]] = []
    customer_countries: list[str] = []
    for idx in range(1, cfg.customers + 1):
        cid = f"CUST-{idx:07d}"
        first = rng.choice(FIRST_NAMES)
        last = rng.choice(LAST_NAMES)
        country, city = rng.choice(COUNTRIES)
        segment = rng.choices(SEGMENTS, weights=SEGMENT_WEIGHTS, k=1)[0]
        signup_dt = base_time - timedelta(days=rng.randint(5, 730), minutes=rng.randint(0, 1439))
        updated_dt = signup_dt + timedelta(days=rng.randint(0, 30))
        if updated_dt > base_time:
            updated_dt = base_time - timedelta(minutes=rng.randint(1, 300))

        customer_countries.append(country)
        customers.append(
            {
                "customer_id": cid,
                "email": f"{first.lower()}.{last.lower().replace('-', '')}.{idx}@synthetic.example.com",
                "full_name": f"{first} {last}",
                "country": country,
                "city": city,
                "segment": segment,
                "signup_ts": _iso(signup_dt),
                "updated_at": _iso(updated_dt),
            }
        )
    counts["customers"] = _write_entity_files(output_dir, "customers", customers)

    # 2. Products
    products: list[dict[str, object]] = []
    product_prices: list[Decimal] = []
    for idx in range(1, cfg.products + 1):
        pid = f"PROD-{idx:06d}"
        category, (low, high) = rng.choice(CATEGORIES)
        unit_price = Decimal(_money(rng.uniform(low, high)))
        margin = Decimal(str(round(rng.uniform(0.45, 0.78), 2)))
        cost_price = (unit_price * margin).quantize(Decimal("0.01"))
        created_dt = base_time - timedelta(days=rng.randint(30, 500))
        updated_dt = created_dt + timedelta(days=rng.randint(0, 60))
        if updated_dt > base_time:
            updated_dt = base_time

        product_prices.append(unit_price)
        products.append(
            {
                "product_id": pid,
                "sku": f"SKU-{category[:3].upper()}-{idx:06d}",
                "product_name": f"{category} Item {idx:04d}",
                "category": category,
                "unit_price": f"{unit_price:.2f}",
                "cost_price": f"{cost_price:.2f}",
                "is_active": rng.random() > 0.04,
                "created_at": _iso(created_dt),
                "updated_at": _iso(updated_dt),
            }
        )
    counts["products"] = _write_entity_files(output_dir, "products", products)

    # 3. Orders, Order Items, Payments (streamed in chunks for 1M+ scalability)
    orders_csv_path = output_dir / "orders.csv"
    orders_jsonl_path = output_dir / "orders.jsonl"
    items_csv_path = output_dir / "order_items.csv"
    items_jsonl_path = output_dir / "order_items.jsonl"
    payments_csv_path = output_dir / "payments.csv"
    payments_jsonl_path = output_dir / "payments.jsonl"

    order_fields = [
        "order_id", "customer_id", "order_status", "currency",
        "subtotal_amount", "discount_amount", "tax_amount", "total_amount",
        "order_ts", "updated_at",
    ]
    item_fields = [
        "order_item_id", "order_id", "product_id", "quantity",
        "unit_price", "line_total", "updated_at",
    ]
    payment_fields = [
        "payment_id", "order_id", "payment_method", "payment_status",
        "amount", "currency", "paid_at", "updated_at",
    ]

    item_counter = 0
    payment_counter = 0
    with (
        orders_csv_path.open("w", newline="", encoding="utf-8") as o_csv,
        orders_jsonl_path.open("w", encoding="utf-8") as o_json,
        items_csv_path.open("w", newline="", encoding="utf-8") as i_csv,
        items_jsonl_path.open("w", encoding="utf-8") as i_json,
        payments_csv_path.open("w", newline="", encoding="utf-8") as p_csv,
        payments_jsonl_path.open("w", encoding="utf-8") as p_json,
    ):
        o_writer = csv.DictWriter(o_csv, fieldnames=order_fields)
        i_writer = csv.DictWriter(i_csv, fieldnames=item_fields)
        p_writer = csv.DictWriter(p_csv, fieldnames=payment_fields)
        o_writer.writeheader()
        i_writer.writeheader()
        p_writer.writeheader()

        for o_idx in range(1, cfg.orders + 1):
            oid = f"ORD-{o_idx:08d}"
            cust_idx = rng.randint(1, cfg.customers)
            cid = f"CUST-{cust_idx:07d}"
            status = rng.choices(ORDER_STATUSES, weights=ORDER_STATUS_WEIGHTS, k=1)[0]
            order_dt = base_time - timedelta(
                days=rng.randint(0, 180),
                hours=rng.randint(0, 23),
                minutes=rng.randint(0, 59),
            )
            updated_dt = order_dt + timedelta(hours=rng.randint(0, 72))
            if updated_dt > base_time:
                updated_dt = base_time

            n_items = rng.choices([1, 2, 3, 4], weights=[0.48, 0.30, 0.15, 0.07], k=1)[0]
            subtotal = Decimal("0.00")
            for _ in range(n_items):
                item_counter += 1
                prod_idx = rng.randint(1, cfg.products)
                qty = rng.choices([1, 2, 3], weights=[0.72, 0.20, 0.08], k=1)[0]
                u_price = product_prices[prod_idx - 1]
                line_total = (u_price * qty).quantize(Decimal("0.01"))
                subtotal += line_total

                item_row = {
                    "order_item_id": f"ITEM-{item_counter:09d}",
                    "order_id": oid,
                    "product_id": f"PROD-{prod_idx:06d}",
                    "quantity": qty,
                    "unit_price": f"{u_price:.2f}",
                    "line_total": f"{line_total:.2f}",
                    "updated_at": _iso(updated_dt),
                }
                i_writer.writerow(item_row)
                i_json.write(json.dumps(item_row) + "\n")

            discount_rate = Decimal("0.10") if rng.random() < 0.18 else Decimal("0.00")
            discount = (subtotal * discount_rate).quantize(Decimal("0.01"))
            taxable = subtotal - discount
            tax = (taxable * Decimal("0.05")).quantize(Decimal("0.01"))
            total = (taxable + tax).quantize(Decimal("0.01"))

            order_row = {
                "order_id": oid,
                "customer_id": cid,
                "order_status": status,
                "currency": "USD",
                "subtotal_amount": f"{subtotal:.2f}",
                "discount_amount": f"{discount:.2f}",
                "tax_amount": f"{tax:.2f}",
                "total_amount": f"{total:.2f}",
                "order_ts": _iso(order_dt),
                "updated_at": _iso(updated_dt),
            }
            o_writer.writerow(order_row)
            o_json.write(json.dumps(order_row) + "\n")

            # Payment record linked to order
            payment_counter += 1
            if status == "refunded":
                p_status = "refunded"
            elif status == "cancelled":
                p_status = "failed"
            elif status == "pending":
                p_status = "authorized"
            else:
                p_status = "captured"

            paid_dt = order_dt + timedelta(minutes=rng.randint(1, 25))
            pay_row = {
                "payment_id": f"PAY-{payment_counter:08d}",
                "order_id": oid,
                "payment_method": rng.choices(PAYMENT_METHODS, weights=PAYMENT_WEIGHTS, k=1)[0],
                "payment_status": p_status,
                "amount": f"{total:.2f}",
                "currency": "USD",
                "paid_at": _iso(paid_dt) if p_status != "failed" else "",
                "updated_at": _iso(updated_dt),
            }
            p_writer.writerow(pay_row)
            p_json.write(json.dumps(pay_row) + "\n")

    counts["orders"] = cfg.orders
    counts["order_items"] = item_counter
    counts["payments"] = payment_counter

    # 4. Events (clickstream with late-arriving ingest_ts simulation)
    events_csv_path = output_dir / "events.csv"
    events_jsonl_path = output_dir / "events.jsonl"
    event_fields = [
        "event_id", "customer_id", "session_id", "event_type",
        "product_id", "event_ts", "ingest_ts", "device_type", "country",
    ]
    with (
        events_csv_path.open("w", newline="", encoding="utf-8") as e_csv,
        events_jsonl_path.open("w", encoding="utf-8") as e_json,
    ):
        e_writer = csv.DictWriter(e_csv, fieldnames=event_fields)
        e_writer.writeheader()
        for e_idx in range(1, cfg.events + 1):
            cust_idx = rng.randint(1, cfg.customers)
            prod_idx = rng.randint(1, cfg.products)
            ev_dt = base_time - timedelta(
                days=rng.randint(0, 90),
                hours=rng.randint(0, 23),
                minutes=rng.randint(0, 59),
            )
            # Simulate occasional late-arriving events (up to 48 hours ingest delay)
            delay_mins = rng.randint(0, 2880) if rng.random() < 0.08 else rng.randint(0, 5)
            ingest_dt = min(base_time, ev_dt + timedelta(minutes=delay_mins))

            ev_row = {
                "event_id": f"EVT-{e_idx:09d}",
                "customer_id": f"CUST-{cust_idx:07d}",
                "session_id": f"SESS-{cust_idx:07d}-{rng.randint(1, 8):02d}",
                "event_type": rng.choices(EVENT_TYPES, weights=EVENT_WEIGHTS, k=1)[0],
                "product_id": f"PROD-{prod_idx:06d}",
                "event_ts": _iso(ev_dt),
                "ingest_ts": _iso(ingest_dt),
                "device_type": rng.choices(DEVICES, weights=DEVICE_WEIGHTS, k=1)[0],
                "country": customer_countries[cust_idx - 1],
            }
            e_writer.writerow(ev_row)
            e_json.write(json.dumps(ev_row) + "\n")

    counts["events"] = cfg.events

    # Write manifest with explicit synthetic disclaimer
    manifest = {
        "synthetic_data_disclaimer": (
            "All datasets in this directory are deterministically generated synthetic retail records "
            "for engineering demonstration and benchmarking. Not real company data."
        ),
        "scale": scale,
        "seed": seed,
        "generated_anchor_utc": _iso(base_time),
        "entity_counts": counts,
        "total_records": sum(counts.values()),
    }
    (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return counts


def _write_entity_files(output_dir: Path, entity: str, rows: list[dict[str, object]]) -> int:
    if not rows:
        return 0
    csv_path = output_dir / f"{entity}.csv"
    jsonl_path = output_dir / f"{entity}.jsonl"
    fieldnames = list(rows[0].keys())
    with csv_path.open("w", newline="", encoding="utf-8") as cf:
        writer = csv.DictWriter(cf, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    with jsonl_path.open("w", encoding="utf-8") as jf:
        for row in rows:
            jf.write(json.dumps(row) + "\n")
    return len(rows)
