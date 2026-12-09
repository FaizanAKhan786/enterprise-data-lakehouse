"""Day 1 unit smoke tests for configuration, SQL schema, and synthetic dataset generation."""

from __future__ import annotations

import csv
import json
from decimal import Decimal
from pathlib import Path

import pytest

from config.settings import Settings
from ingestion.data_generator import generate_retail_dataset

PROJECT_ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.unit
def test_settings_defaults() -> None:
    settings = Settings()
    assert settings.project_name == "enterprise-data-lakehouse"
    assert settings.timezone == "Asia/Qatar"
    assert "postgresql+psycopg://" in settings.postgres_dsn


@pytest.mark.unit
def test_required_project_structure_exists() -> None:
    expected_paths = [
        "docker-compose.yml",
        "Dockerfile",
        ".env.example",
        ".gitignore",
        "README.md",
        "ROADMAP.md",
        "PROJECT_STATUS.md",
        "sql/init/01_init_schemas.sql",
        "docs/architecture.md",
        "docs/acceptance_checklist.md",
        "ingestion/data_generator.py",
        "scripts/generate_dataset.py",
    ]
    for rel in expected_paths:
        assert (PROJECT_ROOT / rel).exists(), f"Missing required file: {rel}"


@pytest.mark.unit
def test_sql_init_defines_expected_schemas_and_tables() -> None:
    sql_text = (PROJECT_ROOT / "sql/init/01_init_schemas.sql").read_text(encoding="utf-8")
    for schema in ("source_oltp", "metadata", "warehouse"):
        assert f"CREATE SCHEMA IF NOT EXISTS {schema};" in sql_text
    for table in ("customers", "products", "orders", "order_items", "payments", "events"):
        assert f"CREATE TABLE IF NOT EXISTS source_oltp.{table}" in sql_text
    assert "CREATE TABLE IF NOT EXISTS metadata.ingestion_watermarks" in sql_text
    assert "CREATE TABLE IF NOT EXISTS metadata.pipeline_runs" in sql_text


@pytest.mark.unit
def test_demo_dataset_generation_deterministic_and_valid(tmp_path: Path) -> None:
    out1 = tmp_path / "run1"
    out2 = tmp_path / "run2"

    counts1 = generate_retail_dataset(out1, scale="demo", seed=42)
    counts2 = generate_retail_dataset(out2, scale="demo", seed=42)

    assert counts1 == counts2
    assert sum(counts1.values()) >= 10_000

    # Verify manifest disclaimer
    manifest = json.loads((out1 / "manifest.json").read_text(encoding="utf-8"))
    assert "synthetic" in manifest["synthetic_data_disclaimer"].lower()
    assert manifest["total_records"] == sum(counts1.values())

    # Verify determinism across identical runs
    assert (out1 / "orders.csv").read_text(encoding="utf-8") == (
        out2 / "orders.csv"
    ).read_text(encoding="utf-8")

    # Verify currency precision and referential integrity on orders & items
    with (out1 / "customers.csv").open(encoding="utf-8") as cf:
        customer_ids = {row["customer_id"] for row in csv.DictReader(cf)}
    with (out1 / "orders.csv").open(encoding="utf-8") as of:
        orders = list(csv.DictReader(of))

    assert len(orders) == 2500
    for order in orders[:100]:
        assert order["customer_id"] in customer_ids
        total = Decimal(order["total_amount"])
        subtotal = Decimal(order["subtotal_amount"])
        discount = Decimal(order["discount_amount"])
        tax = Decimal(order["tax_amount"])
        assert total == (subtotal - discount + tax).quantize(Decimal("0.01"))
