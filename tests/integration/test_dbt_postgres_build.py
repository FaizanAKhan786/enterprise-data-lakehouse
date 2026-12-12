"""Integration tests for dbt-postgres source freshness, build, and analytics queries."""

from __future__ import annotations

from pathlib import Path

import psycopg
import pytest

from config.settings import Settings
from scripts.generate_dataset import generate_dataset
from scripts.init_db import apply_init_sql
from scripts.orchestrate_e2e import run_local_dag_pipeline, task_dbt_build


@pytest.mark.integration
def test_dbt_postgres_build_and_analytics_queries(tmp_path: Path) -> None:
    settings = Settings()
    try:
        with psycopg.connect(settings.postgres_dsn, connect_timeout=2) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
    except psycopg.Error as exc:
        pytest.skip(f"PostgreSQL unavailable for dbt integration test: {exc}")

    apply_init_sql(settings.postgres_dsn, Path("sql/init/01_init_schemas_and_tables.sql"))
    src_dir = tmp_path / "raw"
    generate_dataset(output_dir=src_dir, total_scale=200, seed=101)

    summary = run_local_dag_pipeline(
        source_mode="files",
        source_dir=src_dir,
        landing_dir=tmp_path / "landing",
        bronze_dir=tmp_path / "bronze",
        silver_dir=tmp_path / "silver",
        gold_dir=tmp_path / "gold",
        checkpoint_dir=tmp_path / "checkpoints",
        postgres_dsn=settings.postgres_dsn,
        logical_date="2026-12-13",
    )
    assert summary["status"] == "success"

    dbt_res = task_dbt_build(
        project_dir=Path("dbt_project"),
        profiles_dir=Path("dbt_project"),
        run_freshness=True,
    )
    assert all(cmd["returncode"] == 0 for cmd in dbt_res["commands"])

    with psycopg.connect(settings.postgres_dsn) as conn:
        with conn.cursor() as cur:
            for sql_file in sorted(Path("sql/analytics").glob("*.sql")):
                cur.execute(sql_file.read_text(encoding="utf-8"))
                cur.fetchall()
