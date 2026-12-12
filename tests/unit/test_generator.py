"""Unit tests for Day 1 configuration and deterministic dataset generator."""

from __future__ import annotations

import csv
import json
from decimal import Decimal
from pathlib import Path

import pytest

from config.settings import Settings
from scripts.generate_dataset import ScalePlan, generate_dataset


@pytest.mark.unit
def test_settings_builds_postgres_dsn() -> None:
    settings = Settings(
        postgres_user="alice",
        postgres_password="secret",
        postgres_host="db.local",
        postgres_port=5433,
        postgres_db="warehouse",
    )
    assert settings.postgres_dsn == "postgresql://alice:secret@db.local:5433/warehouse"


@pytest.mark.unit
def test_scale_plan_produces_target_volume() -> None:
    plan = ScalePlan.from_total_scale(10000)
    assert plan.customers > 0
    assert plan.products > 0
    assert plan.orders > 0
    assert plan.events > 0


@pytest.mark.unit
def test_generate_dataset_is_deterministic_and_valid(tmp_path: Path) -> None:
    out_a = tmp_path / "run_a"
    out_b = tmp_path / "run_b"

    manifest_a = generate_dataset(output_dir=out_a, total_scale=500, seed=123)
    manifest_b = generate_dataset(output_dir=out_b, total_scale=500, seed=123)

    assert manifest_a["synthetic_data"] is True
    assert manifest_a["counts"] == manifest_b["counts"]
    assert manifest_a["counts"]["total_records"] >= 500

    for filename in (
        "customers.csv",
        "products.csv",
        "orders.csv",
        "order_items.csv",
        "payments.jsonl",
        "events.jsonl",
    ):
        assert (out_a / filename).read_text(encoding="utf-8") == (out_b / filename).read_text(
            encoding="utf-8"
        )

    # Verify currency precision and order total arithmetic
    with (out_a / "orders.csv").open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
        assert len(rows) == manifest_a["counts"]["orders"]
        for row in rows:
            subtotal = Decimal(row["subtotal_amount"])
            discount = Decimal(row["discount_amount"])
            tax = Decimal(row["tax_amount"])
            total = Decimal(row["total_amount"])
            assert subtotal - discount + tax == total

    # Verify JSONL structure
    with (out_a / "payments.jsonl").open("r", encoding="utf-8") as f:
        payments = [json.loads(line) for line in f]
        assert len(payments) == manifest_a["counts"]["payments"]
        assert all("payment_id" in p and "order_id" in p for p in payments)
