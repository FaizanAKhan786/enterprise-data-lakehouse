"""Simulate deterministic incremental updates and late-arriving retail records."""

from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

from config import configure_logging, get_logger, get_settings


def _det_uuid(rng: random.Random) -> str:
    return str(UUID(int=rng.getrandbits(128), version=4))


def simulate_incremental_batch(
    source_dir: Path,
    updates_count: int = 5,
    new_orders_count: int = 10,
    seed: int = 2026,
) -> dict[str, Any]:
    """Apply deterministic late updates to existing orders and append new orders/payments/events."""
    logger = get_logger(__name__)
    rng = random.Random(seed)

    orders_path = source_dir / "orders.csv"
    customers_path = source_dir / "customers.csv"
    payments_path = source_dir / "payments.jsonl"
    events_path = source_dir / "events.jsonl"

    if not orders_path.exists() or not customers_path.exists():
        raise FileNotFoundError(f"Expected generated source files in {source_dir}")

    with customers_path.open("r", newline="", encoding="utf-8") as f:
        customers = list(csv.DictReader(f))
    customer_ids = [c["customer_id"] for c in customers]
    customer_countries = {c["customer_id"]: c["country"] for c in customers}

    with orders_path.open("r", newline="", encoding="utf-8") as f:
        orders = list(csv.DictReader(f))
        order_fields = list(orders[0].keys())

    max_order_wm = max(datetime.fromisoformat(r["updated_at"]) for r in orders).astimezone(UTC)
    updated_order_ids: list[str] = []

    for idx in range(min(updates_count, len(orders))):
        orders[idx]["order_status"] = "shipped" if orders[idx]["order_status"] != "shipped" else "completed"
        orders[idx]["updated_at"] = (max_order_wm + timedelta(hours=2, minutes=idx + 1)).isoformat()
        updated_order_ids.append(orders[idx]["order_id"])

    new_order_ids: list[str] = []
    new_payments: list[dict[str, Any]] = []
    new_events: list[dict[str, Any]] = []

    for idx in range(new_orders_count):
        cid = rng.choice(customer_ids)
        oid = _det_uuid(rng)
        subtotal = Decimal("100.00")
        discount = Decimal("10.00")
        tax = Decimal("4.50")
        total = Decimal("94.50")
        # Include one late-arriving order (older order_timestamp, fresh updated_at)
        order_ts = (
            max_order_wm - timedelta(days=5)
            if idx == 0
            else max_order_wm + timedelta(hours=3, minutes=idx)
        )
        updated_at = max_order_wm + timedelta(hours=3, minutes=idx + 1)

        orders.append(
            {
                "order_id": oid,
                "customer_id": cid,
                "order_status": "completed",
                "order_channel": "web",
                "currency": "USD",
                "subtotal_amount": f"{subtotal:.2f}",
                "discount_amount": f"{discount:.2f}",
                "tax_amount": f"{tax:.2f}",
                "total_amount": f"{total:.2f}",
                "shipping_country": customer_countries[cid],
                "order_timestamp": order_ts.isoformat(),
                "updated_at": updated_at.isoformat(),
            }
        )
        new_order_ids.append(oid)

        pay_id = _det_uuid(rng)
        new_payments.append(
            {
                "payment_id": pay_id,
                "order_id": oid,
                "payment_method": "card",
                "payment_status": "captured",
                "amount": f"{total:.2f}",
                "currency": "USD",
                "transaction_ref": f"TXN-INC-{seed}-{idx + 1:04d}",
                "paid_at": updated_at.isoformat(),
                "updated_at": updated_at.isoformat(),
            }
        )

    if events_path.exists():
        existing_events = [
            json.loads(line)
            for line in events_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        max_evt_wm = max(
            datetime.fromisoformat(e["event_timestamp"]) for e in existing_events
        ).astimezone(UTC)
    else:
        max_evt_wm = max_order_wm

    for idx in range(new_orders_count):
        eid = _det_uuid(rng)
        evt_ts = max_evt_wm + timedelta(hours=3, minutes=idx + 1)
        new_events.append(
            {
                "event_id": eid,
                "customer_id": rng.choice(customer_ids),
                "session_id": f"sess-inc-{seed}-{idx + 1:04d}",
                "event_type": "purchase",
                "product_id": None,
                "page_url": "/checkout/complete",
                "device_type": "desktop",
                "event_timestamp": evt_ts.isoformat(),
            }
        )

    with orders_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=order_fields)
        writer.writeheader()
        writer.writerows(orders)

    with payments_path.open("a", encoding="utf-8") as f:
        for pay in new_payments:
            f.write(json.dumps(pay) + "\n")

    with events_path.open("a", encoding="utf-8") as f:
        for evt in new_events:
            f.write(json.dumps(evt) + "\n")

    summary = {
        "source_dir": str(source_dir),
        "updated_orders": len(updated_order_ids),
        "new_orders": len(new_order_ids),
        "new_payments": len(new_payments),
        "new_events": len(new_events),
    }
    logger.info("incremental_batch_simulated", **summary)
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulate incremental updates and late records.")
    parser.add_argument("--source-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--updates", type=int, default=5)
    parser.add_argument("--new-orders", type=int, default=10)
    parser.add_argument("--seed", type=int, default=2026)
    args = parser.parse_args()

    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    result = simulate_incremental_batch(
        source_dir=args.source_dir,
        updates_count=args.updates,
        new_orders_count=args.new_orders,
        seed=args.seed,
    )
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
