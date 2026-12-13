"""Deterministic synthetic retail/e-commerce dataset generator.

Generates realistic multi-entity datasets covering core operational tables
(`customers`, `products`, `orders`, `order_items`, `payments`, `events`) and
extended enterprise entities (`refunds`, `returns`, `inventory`, `stores`,
`suppliers`, `employees`, `campaigns`, `shipping`, `fx_rates`), plus controllable
data-quality and schema-drift anomaly scenarios for testing.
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
import pyarrow as pa
import pyarrow.parquet as pq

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
COUNTRIES_AND_CITIES: tuple[tuple[str, str, str], ...] = (
    ("QA", "Doha", "MENA"),
    ("AE", "Dubai", "MENA"),
    ("SA", "Riyadh", "MENA"),
    ("US", "Austin", "NA"),
    ("GB", "London", "EMEA"),
    ("DE", "Berlin", "EMEA"),
    ("SG", "Singapore", "APAC"),
    ("IN", "Bengaluru", "APAC"),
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
CARRIERS = ("DHL", "Aramex", "FedEx", "UPS")
REFUND_REASONS = ("damaged_item", "size_mismatch", "late_delivery", "customer_changed_mind")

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
    include_extended: bool = False,
    export_parquet: bool = False,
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
        include_extended=include_extended,
        plan={
            "customers": plan.customers,
            "products": plan.products,
            "orders": plan.orders,
            "events": plan.events,
        },
    )

    # Pre-generate stores, suppliers, employees, campaigns if extended mode is enabled
    stores_ids: list[str] = []
    suppliers_ids: list[str] = []
    campaign_ids: list[str] = []
    ext_counts: dict[str, int] = {}

    if include_extended:
        num_stores = max(8, min(50, plan.customers // 40))
        stores_path = output_dir / "stores.csv"
        with stores_path.open("w", newline="", encoding="utf-8") as f_st:
            w_st = csv.writer(f_st)
            w_st.writerow(
                [
                    "store_id",
                    "store_code",
                    "store_name",
                    "store_type",
                    "country",
                    "city",
                    "region",
                    "opened_date",
                    "is_active",
                    "updated_at",
                ]
            )
            for idx in range(num_stores):
                sid = _deterministic_uuid(rng)
                country, city, region = COUNTRIES_AND_CITIES[idx % len(COUNTRIES_AND_CITIES)]
                st_type = "online" if idx == 0 else ("flagship" if idx % 3 == 0 else "retail")
                opened = (ANCHOR_START - timedelta(days=rng.randint(180, 1200))).date()
                upd = ANCHOR_START + timedelta(days=rng.randint(0, 60))
                w_st.writerow(
                    [
                        sid,
                        f"STR-{country}-{idx + 1:03d}",
                        f"{city} {st_type.title()} Store {idx + 1}",
                        st_type,
                        country,
                        city,
                        region,
                        opened.isoformat(),
                        True,
                        upd.isoformat(),
                    ]
                )
                stores_ids.append(sid)
        ext_counts["stores"] = num_stores

        num_suppliers = max(5, min(30, plan.products // 5))
        sup_path = output_dir / "suppliers.csv"
        with sup_path.open("w", newline="", encoding="utf-8") as f_sup:
            w_sup = csv.writer(f_sup)
            w_sup.writerow(
                [
                    "supplier_id",
                    "supplier_code",
                    "supplier_name",
                    "country",
                    "lead_time_days",
                    "reliability_score",
                    "is_active",
                    "updated_at",
                ]
            )
            for idx in range(num_suppliers):
                sup_id = _deterministic_uuid(rng)
                country, _, _ = COUNTRIES_AND_CITIES[idx % len(COUNTRIES_AND_CITIES)]
                upd = ANCHOR_START + timedelta(days=rng.randint(0, 45))
                w_sup.writerow(
                    [
                        sup_id,
                        f"SUP-{idx + 1:04d}",
                        f"Global Supply Partner {idx + 1}",
                        country,
                        rng.randint(2, 21),
                        round(rng.uniform(0.82, 0.99), 2),
                        True,
                        upd.isoformat(),
                    ]
                )
                suppliers_ids.append(sup_id)
        ext_counts["suppliers"] = num_suppliers

        num_employees = num_stores * 3
        emp_path = output_dir / "employees.csv"
        with emp_path.open("w", newline="", encoding="utf-8") as f_emp:
            w_emp = csv.writer(f_emp)
            w_emp.writerow(
                [
                    "employee_id",
                    "store_id",
                    "first_name",
                    "last_name",
                    "role",
                    "hire_date",
                    "is_active",
                    "updated_at",
                ]
            )
            for idx in range(num_employees):
                eid = _deterministic_uuid(rng)
                st_id = stores_ids[idx % len(stores_ids)]
                hire = (ANCHOR_START - timedelta(days=rng.randint(60, 900))).date()
                upd = ANCHOR_START + timedelta(days=rng.randint(0, 30))
                w_emp.writerow(
                    [
                        eid,
                        st_id,
                        rng.choice(FIRST_NAMES),
                        rng.choice(LAST_NAMES),
                        rng.choice(("store_manager", "associate", "fulfillment_lead")),
                        hire.isoformat(),
                        True,
                        upd.isoformat(),
                    ]
                )
        ext_counts["employees"] = num_employees

        num_campaigns = 8
        camp_path = output_dir / "campaigns.jsonl"
        with camp_path.open("w", encoding="utf-8") as f_camp:
            for idx in range(num_campaigns):
                camp_id = _deterministic_uuid(rng)
                start_d = (ANCHOR_START + timedelta(days=idx * 30)).date()
                end_d = start_d + timedelta(days=28)
                budget = Decimal("25000.00") + Decimal(idx * 2500)
                spend = _quantize(budget * Decimal(str(round(rng.uniform(0.65, 0.98), 2))))
                f_camp.write(
                    json.dumps(
                        {
                            "campaign_id": camp_id,
                            "campaign_name": f"Retail Campaign Q{(idx % 4) + 1}-{idx + 1}",
                            "channel": rng.choice(("search", "social", "email", "affiliate")),
                            "budget_amount": f"{budget:.2f}",
                            "spend_amount": f"{spend:.2f}",
                            "currency": "USD",
                            "start_date": start_d.isoformat(),
                            "end_date": end_d.isoformat(),
                            "updated_at": (ANCHOR_START + timedelta(days=idx * 30 + 15)).isoformat(),
                        }
                    )
                    + "\n"
                )
                campaign_ids.append(camp_id)
        ext_counts["campaigns"] = num_campaigns

        fx_path = output_dir / "fx_rates.jsonl"
        fx_pairs = (
            ("EUR", "0.9200"),
            ("GBP", "0.7900"),
            ("QAR", "3.6400"),
            ("AED", "3.6725"),
            ("SAR", "3.7500"),
            ("SGD", "1.3400"),
            ("INR", "83.5000"),
        )
        with fx_path.open("w", encoding="utf-8") as f_fx:
            for target_ccy, rate_str in fx_pairs:
                f_fx.write(
                    json.dumps(
                        {
                            "rate_id": f"USD_{target_ccy}_2026-10-30",
                            "base_currency": "USD",
                            "target_currency": target_ccy,
                            "rate": rate_str,
                            "rate_date": "2026-10-30",
                            "fetched_at": (ANCHOR_START + timedelta(days=302)).isoformat(),
                        }
                    )
                    + "\n"
                )
        ext_counts["fx_rates"] = len(fx_pairs)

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
            country, city, _ = rng.choice(COUNTRIES_AND_CITIES)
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
    product_costs: dict[str, Decimal] = {}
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
            product_costs[pid] = cost_price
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

    if include_extended:
        inv_path = output_dir / "inventory.csv"
        inv_count = 0
        with inv_path.open("w", newline="", encoding="utf-8") as f_inv:
            w_inv = csv.writer(f_inv)
            w_inv.writerow(
                [
                    "inventory_id",
                    "product_id",
                    "store_id",
                    "quantity_on_hand",
                    "reorder_level",
                    "unit_cost",
                    "snapshot_date",
                    "updated_at",
                ]
            )
            for pid in product_ids[: min(len(product_ids), 100)]:
                for sid in stores_ids[: min(len(stores_ids), 5)]:
                    inv_count += 1
                    w_inv.writerow(
                        [
                            _deterministic_uuid(rng),
                            pid,
                            sid,
                            rng.randint(5, 250),
                            rng.randint(10, 30),
                            f"{product_costs[pid]:.2f}",
                            "2026-10-30",
                            (ANCHOR_START + timedelta(days=302)).isoformat(),
                        ]
                    )
        ext_counts["inventory"] = inv_count

    orders_path = output_dir / "orders.csv"
    order_items_path = output_dir / "order_items.csv"
    payments_path = output_dir / "payments.jsonl"
    events_path = output_dir / "events.jsonl"
    refunds_path = output_dir / "refunds.jsonl"
    returns_path = output_dir / "returns.csv"
    shipping_path = output_dir / "shipping.csv"

    orders_rows: list[tuple[Any, ...]] = []
    order_items_rows: list[tuple[Any, ...]] = []
    payments_rows: list[tuple[Any, ...]] = []
    events_rows: list[tuple[Any, ...]] = []

    order_item_count = 0
    payment_count = 0
    refund_count = 0
    return_count = 0
    shipping_count = 0

    pg_order_cap = postgres_order_limit if postgres_order_limit is not None else plan.orders

    f_ref = refunds_path.open("w", encoding="utf-8") if include_extended else None
    f_ret = returns_path.open("w", newline="", encoding="utf-8") if include_extended else None
    f_shp = shipping_path.open("w", newline="", encoding="utf-8") if include_extended else None
    ret_writer = csv.writer(f_ret) if f_ret else None
    shp_writer = csv.writer(f_shp) if f_shp else None
    if ret_writer:
        ret_writer.writerow(
            [
                "return_id",
                "order_id",
                "order_item_id",
                "product_id",
                "customer_id",
                "return_reason",
                "return_status",
                "quantity_returned",
                "returned_at",
                "updated_at",
            ]
        )
    if shp_writer:
        shp_writer.writerow(
            [
                "shipment_id",
                "order_id",
                "carrier",
                "service_level",
                "shipping_cost",
                "shipped_at",
                "delivered_at",
                "shipment_status",
                "updated_at",
            ]
        )

    try:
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
                late_hours = rng.randint(1, 72) if rng.random() < 0.15 else rng.randint(0, 4)
                updated_at = order_ts + timedelta(hours=late_hours)

                num_items = rng.choices([1, 2, 3], weights=[0.50, 0.35, 0.15], k=1)[0]
                subtotal = Decimal("0.00")
                discount_sum = Decimal("0.00")
                collect_pg = postgres_dsn is not None and o_idx < pg_order_cap
                first_item_info: tuple[str, str] | None = None

                for _ in range(num_items):
                    oi_id = _deterministic_uuid(rng)
                    pid = rng.choice(product_ids)
                    if first_item_info is None:
                        first_item_info = (oi_id, pid)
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

                attempts = 2 if rng.random() < 0.03 else 1
                last_pay_id = ""
                for attempt_idx in range(attempts):
                    pay_id = _deterministic_uuid(rng)
                    last_pay_id = pay_id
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

                if include_extended and shp_writer and status in {"completed", "shipped"}:
                    shipped_at = order_ts + timedelta(hours=6)
                    delivered_at = order_ts + timedelta(days=rng.randint(1, 5))
                    shp_writer.writerow(
                        [
                            _deterministic_uuid(rng),
                            oid,
                            rng.choice(CARRIERS),
                            rng.choice(("standard", "express")),
                            f"{Decimal(str(round(rng.uniform(4.99, 24.99), 2))):.2f}",
                            shipped_at.isoformat(),
                            delivered_at.isoformat() if status == "completed" else "",
                            "delivered" if status == "completed" else "in_transit",
                            delivered_at.isoformat() if status == "completed" else shipped_at.isoformat(),
                        ]
                    )
                    shipping_count += 1

                if include_extended and f_ref and ret_writer and status == "cancelled" and first_item_info:
                    ref_ts = updated_at + timedelta(hours=1)
                    f_ref.write(
                        json.dumps(
                            {
                                "refund_id": _deterministic_uuid(rng),
                                "order_id": oid,
                                "payment_id": last_pay_id,
                                "refund_amount": f"{total_amount:.2f}",
                                "currency": "USD",
                                "refund_reason": rng.choice(REFUND_REASONS),
                                "refund_status": "settled",
                                "refunded_at": ref_ts.isoformat(),
                                "updated_at": ref_ts.isoformat(),
                            }
                        )
                        + "\n"
                    )
                    refund_count += 1
                    ret_writer.writerow(
                        [
                            _deterministic_uuid(rng),
                            oid,
                            first_item_info[0],
                            first_item_info[1],
                            cid,
                            rng.choice(REFUND_REASONS),
                            "approved",
                            1,
                            ref_ts.isoformat(),
                            ref_ts.isoformat(),
                        ]
                    )
                    return_count += 1
    finally:
        if f_ref:
            f_ref.close()
        if f_ret:
            f_ret.close()
        if f_shp:
            f_shp.close()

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

    counts: dict[str, int] = {
        "customers": plan.customers,
        "products": plan.products,
        "orders": plan.orders,
        "order_items": order_item_count,
        "payments": payment_count,
        "events": plan.events,
    }
    if include_extended:
        ext_counts["refunds"] = refund_count
        ext_counts["returns"] = return_count
        ext_counts["shipping"] = shipping_count
        counts.update(ext_counts)
    counts["total_records"] = sum(counts.values())

    if export_parquet:
        _export_generated_to_parquet(output_dir)

    files_map = {
        "customers": "customers.csv",
        "products": "products.csv",
        "orders": "orders.csv",
        "order_items": "order_items.csv",
        "payments": "payments.jsonl",
        "events": "events.jsonl",
    }
    if include_extended:
        files_map.update(
            {
                "refunds": "refunds.jsonl",
                "returns": "returns.csv",
                "inventory": "inventory.csv",
                "stores": "stores.csv",
                "suppliers": "suppliers.csv",
                "employees": "employees.csv",
                "campaigns": "campaigns.jsonl",
                "shipping": "shipping.csv",
                "fx_rates": "fx_rates.jsonl",
            }
        )

    manifest = {
        "synthetic_data": True,
        "disclaimer": (
            "Deterministically generated synthetic retail/e-commerce dataset for engineering "
            "demonstration and benchmarking; not real company data."
        ),
        "seed": seed,
        "requested_scale": total_scale,
        "include_extended": include_extended,
        "counts": counts,
        "files": files_map,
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


def _export_generated_to_parquet(output_dir: Path) -> None:
    """Convert generated CSV/JSONL files into Parquet side-by-side for Parquet adapter testing."""
    for csv_file in output_dir.glob("*.csv"):
        with csv_file.open("r", newline="", encoding="utf-8") as handle:
            rows = list(csv.DictReader(handle))
        if rows:
            pq.write_table(pa.Table.from_pylist(rows), output_dir / f"{csv_file.stem}.parquet")
    for jsonl_file in output_dir.glob("*.jsonl"):
        rows = [
            json.loads(line)
            for line in jsonl_file.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        if rows:
            pq.write_table(pa.Table.from_pylist(rows), output_dir / f"{jsonl_file.stem}.parquet")


def inject_anomalies(
    source_dir: Path,
    scenarios: tuple[str, ...] = (
        "missing_fields",
        "duplicate_ids",
        "invalid_currency",
        "schema_drift",
        "late_payments",
        "partial_refunds",
        "deletes",
        "new_customer_attributes",
    ),
) -> dict[str, Any]:
    """Inject controllable data-quality, schema-drift, and CDC scenarios into generated files."""
    summary: dict[str, Any] = {"scenarios_applied": list(scenarios)}

    orders_path = source_dir / "orders.csv"
    with orders_path.open("r", newline="", encoding="utf-8") as f:
        orders = list(csv.DictReader(f))
        order_fields = list(orders[0].keys())

    max_order_wm = max(datetime.fromisoformat(r["updated_at"]) for r in orders).astimezone(UTC)

    if "duplicate_ids" in scenarios and orders:
        dup = dict(orders[0])
        orders.append(dup)
        summary["duplicate_order_id"] = dup["order_id"]

    if "invalid_currency" in scenarios and len(orders) > 1:
        bad_ccy = dict(orders[1])
        bad_ccy["order_id"] = "00000000-0000-4000-8000-badccy000001"
        bad_ccy["currency"] = "ZZZ"
        bad_ccy["updated_at"] = (max_order_wm + timedelta(hours=1)).isoformat()
        orders.append(bad_ccy)
        summary["invalid_currency_order_id"] = bad_ccy["order_id"]

    if "missing_fields" in scenarios and len(orders) > 2:
        missing_row = dict(orders[2])
        missing_row["order_id"] = "00000000-0000-4000-8000-missing00001"
        missing_row["customer_id"] = ""
        missing_row["updated_at"] = (max_order_wm + timedelta(hours=1)).isoformat()
        orders.append(missing_row)
        summary["missing_field_order_id"] = missing_row["order_id"]

    if "schema_drift" in scenarios:
        if "source_app_version" not in order_fields:
            order_fields.append("source_app_version")
        for row in orders:
            row.setdefault("source_app_version", "v2.4-drift")
        summary["schema_drift_column"] = "source_app_version"

    if "deletes" in scenarios and len(orders) > 3:
        if "is_deleted" not in order_fields:
            order_fields.append("is_deleted")
        for row in orders:
            row.setdefault("is_deleted", "false")
        orders[3]["is_deleted"] = "true"
        orders[3]["updated_at"] = (max_order_wm + timedelta(hours=2)).isoformat()
        summary["deleted_order_id"] = orders[3]["order_id"]

    with orders_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=order_fields)
        w.writeheader()
        w.writerows(orders)

    if "late_payments" in scenarios and (source_dir / "payments.jsonl").exists():
        pay_lines = (source_dir / "payments.jsonl").read_text(encoding="utf-8").splitlines()
        first_order = orders[0]
        late_pay = {
            "payment_id": "00000000-0000-4000-8000-latepay00001",
            "order_id": first_order["order_id"],
            "payment_method": "bank_transfer",
            "payment_status": "captured",
            "amount": first_order["total_amount"],
            "currency": "USD",
            "transaction_ref": "TXN-LATE-00001",
            "paid_at": (max_order_wm + timedelta(hours=4)).isoformat(),
            "updated_at": (max_order_wm + timedelta(hours=4)).isoformat(),
        }
        pay_lines.append(json.dumps(late_pay))
        (source_dir / "payments.jsonl").write_text("\n".join(pay_lines) + "\n", encoding="utf-8")
        summary["late_payment_id"] = late_pay["payment_id"]

    if "partial_refunds" in scenarios and (source_dir / "refunds.jsonl").exists():
        ref_lines = (source_dir / "refunds.jsonl").read_text(encoding="utf-8").splitlines()
        target_order = orders[0]
        half_amt = _quantize(Decimal(target_order["total_amount"]) * Decimal("0.50"))
        partial_ref = {
            "refund_id": "00000000-0000-4000-8000-partref00001",
            "order_id": target_order["order_id"],
            "payment_id": summary.get("late_payment_id", "00000000-0000-4000-8000-latepay00001"),
            "refund_amount": f"{half_amt:.2f}",
            "currency": "USD",
            "refund_reason": "partial_item_return",
            "refund_status": "settled",
            "refunded_at": (max_order_wm + timedelta(hours=5)).isoformat(),
            "updated_at": (max_order_wm + timedelta(hours=5)).isoformat(),
        }
        ref_lines.append(json.dumps(partial_ref))
        (source_dir / "refunds.jsonl").write_text("\n".join(ref_lines) + "\n", encoding="utf-8")
        summary["partial_refund_id"] = partial_ref["refund_id"]

    if "new_customer_attributes" in scenarios and (source_dir / "customers.csv").exists():
        cust_path = source_dir / "customers.csv"
        with cust_path.open("r", newline="", encoding="utf-8") as f:
            custs = list(csv.DictReader(f))
            cust_fields = list(custs[0].keys())
        if "loyalty_tier" not in cust_fields:
            cust_fields.append("loyalty_tier")
        max_c_wm = max(datetime.fromisoformat(c["updated_at"]) for c in custs).astimezone(UTC)
        for idx, row in enumerate(custs):
            row["loyalty_tier"] = "diamond" if idx == 0 else "standard"
        custs[0]["city"] = "Singapore"
        custs[0]["segment"] = "vip"
        custs[0]["updated_at"] = (max_c_wm + timedelta(hours=3)).isoformat()
        with cust_path.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=cust_fields)
            w.writeheader()
            w.writerows(custs)
        summary["updated_customer_id"] = custs[0]["customer_id"]

    return summary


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
    parser.add_argument(
        "--include-extended",
        action="store_true",
        help="Also generate extended retail entities (refunds, returns, inventory, stores, suppliers, employees, campaigns, shipping, fx_rates).",
    )
    parser.add_argument(
        "--export-parquet",
        action="store_true",
        help="Also export generated files to Parquet format.",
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
        include_extended=args.include_extended,
        export_parquet=args.export_parquet,
    )


if __name__ == "__main__":
    main()
