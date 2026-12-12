"""Integration tests for Day 4 warehouse loading into PostgreSQL `analytics_dw`."""

from __future__ import annotations

from pathlib import Path

import psycopg
import pytest

from config.settings import Settings
from scripts.generate_dataset import generate_dataset
from scripts.init_db import apply_init_sql
from scripts.orchestrate_e2e import run_local_dag_pipeline


@pytest.mark.integration
def test_e2e_dag_pipeline_loads_postgres_analytics_dw(tmp_path: Path) -> None:
    settings = Settings()
    try:
        with psycopg.connect(settings.postgres_dsn, connect_timeout=2) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
    except psycopg.Error as exc:
        pytest.skip(f"PostgreSQL unavailable for Day 4 integration test: {exc}")

    apply_init_sql(settings.postgres_dsn, Path("sql/init/01_init_schemas_and_tables.sql"))
    src_dir = tmp_path / "raw"
    manifest = generate_dataset(output_dir=src_dir, total_scale=200, seed=77)

    summary = run_local_dag_pipeline(
        source_mode="files",
        source_dir=src_dir,
        landing_dir=tmp_path / "landing",
        bronze_dir=tmp_path / "bronze",
        silver_dir=tmp_path / "silver",
        gold_dir=tmp_path / "gold",
        checkpoint_dir=tmp_path / "checkpoints",
        postgres_dsn=settings.postgres_dsn,
        logical_date="2026-12-12",
    )
    assert summary["status"] == "success"

    with psycopg.connect(settings.postgres_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {settings.postgres_dw_schema}.stg_orders;")
            assert int(cur.fetchone()[0]) >= manifest["counts"]["orders"]
            cur.execute(f"SELECT COUNT(*) FROM {settings.postgres_dw_schema}.gold_daily_orders;")
            assert int(cur.fetchone()[0]) > 0
