"""Integration tests for Day 2 PostgreSQL incremental ingestion and audit watermarks."""

from __future__ import annotations

from pathlib import Path

import psycopg
import pytest

from config.settings import Settings
from ingestion.pipeline import IncrementalIngestionPipeline
from scripts.generate_dataset import generate_dataset
from scripts.init_db import apply_init_sql


@pytest.mark.integration
def test_postgres_incremental_ingestion_double_run(tmp_path: Path) -> None:
    settings = Settings()
    try:
        with psycopg.connect(settings.postgres_dsn, connect_timeout=2) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
    except psycopg.Error as exc:
        pytest.skip(f"PostgreSQL unavailable for Day 2 integration test: {exc}")

    apply_init_sql(settings.postgres_dsn, Path("sql/init/01_init_schemas_and_tables.sql"))
    generate_dataset(
        output_dir=tmp_path / "pg_seed_files",
        total_scale=250,
        seed=55,
        postgres_dsn=settings.postgres_dsn,
    )

    pipeline = IncrementalIngestionPipeline.from_settings(
        source_mode="postgres",
        landing_dir=tmp_path / "pg_landing",
        checkpoint_path=tmp_path / "pg_ckpt.json",
        postgres_dsn=settings.postgres_dsn,
        lookback_minutes=60,
    )
    run1 = {r.entity_name: r for r in pipeline.run(run_id="pg-int-1")}
    run2 = {r.entity_name: r for r in pipeline.run(run_id="pg-int-2")}

    for entity, first in run1.items():
        second = run2[entity]
        assert first.total_landing_records > 0
        assert second.records_new_or_updated == 0
        assert second.total_landing_records == first.total_landing_records

    with psycopg.connect(settings.postgres_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM etl_audit.etl_watermarks WHERE pipeline_name = %s;",
                (pipeline.pipeline_name,),
            )
            assert int(cur.fetchone()[0]) >= 6
