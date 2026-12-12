"""Integration smoke tests for Day 1 PostgreSQL schema and seeding."""

from __future__ import annotations

from pathlib import Path

import psycopg
import pytest

from config.settings import Settings
from scripts.generate_dataset import generate_dataset
from scripts.init_db import apply_init_sql, verify_database_objects


@pytest.mark.integration
def test_postgres_schemas_and_seed_smoke(tmp_path: Path) -> None:
    settings = Settings()
    try:
        with psycopg.connect(settings.postgres_dsn, connect_timeout=2) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
    except psycopg.Error as exc:
        pytest.skip(f"PostgreSQL container unavailable for integration test: {exc}")

    apply_init_sql(settings.postgres_dsn, Path("sql/init/01_init_schemas_and_tables.sql"))
    counts_before = verify_database_objects(settings.postgres_dsn)
    assert "raw_src.orders" in counts_before
    assert "etl_audit.etl_watermarks" in counts_before

    manifest = generate_dataset(
        output_dir=tmp_path / "smoke_raw",
        total_scale=300,
        seed=99,
        postgres_dsn=settings.postgres_dsn,
    )
    counts_after = verify_database_objects(settings.postgres_dsn)
    assert counts_after["raw_src.customers"] >= manifest["counts"]["customers"]
    assert counts_after["raw_src.products"] >= manifest["counts"]["products"]
    assert counts_after["raw_src.orders"] >= manifest["counts"]["orders"]
    assert counts_after["raw_src.order_items"] >= manifest["counts"]["order_items"]
    assert counts_after["raw_src.payments"] >= manifest["counts"]["payments"]
    assert counts_after["raw_src.events"] >= manifest["counts"]["events"]
