"""Pytest integration fixtures ensuring clean PostgreSQL schema isolation between tests."""

from __future__ import annotations

import psycopg
import pytest

from config.settings import Settings


@pytest.fixture(autouse=True)
def reset_postgres_schemas_between_tests() -> None:
    """Drop and reset test schemas before each integration test when PostgreSQL is reachable."""
    settings = Settings()
    try:
        with psycopg.connect(settings.postgres_dsn, connect_timeout=2) as conn:
            with conn.cursor() as cur:
                for schema in (
                    "raw_src",
                    "analytics_dw",
                    "analytics_dw_staging",
                    "analytics_dw_marts",
                    "analytics_dw_seeds",
                    "analytics_dw_snapshots",
                    "etl_audit",
                ):
                    cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE;")
            conn.commit()
    except psycopg.Error:
        # Leave individual tests to pytest.skip cleanly when Postgres is unavailable.
        return
