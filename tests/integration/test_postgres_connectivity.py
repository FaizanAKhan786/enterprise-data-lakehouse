"""Day 1 integration tests for PostgreSQL connectivity and schema initialization."""

from __future__ import annotations

import os

import pytest
from sqlalchemy import create_engine, text

from config.settings import get_settings


def _postgres_available() -> bool:
    if os.getenv("SKIP_POSTGRES_INTEGRATION") == "1":
        return False
    settings = get_settings()
    try:
        engine = create_engine(settings.postgres_dsn, connect_args={"connect_timeout": 3})
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return True
    except Exception:
        return False


@pytest.mark.integration
@pytest.mark.skipif(not _postgres_available(), reason="PostgreSQL instance not reachable")
def test_postgres_schemas_and_tables_exist() -> None:
    settings = get_settings()
    engine = create_engine(settings.postgres_dsn)
    with engine.connect() as conn:
        schemas = {
            row[0]
            for row in conn.execute(
                text("SELECT schema_name FROM information_schema.schemata")
            ).fetchall()
        }
        assert {"source_oltp", "metadata", "warehouse"}.issubset(schemas)

        tables = {
            row[0]
            for row in conn.execute(
                text(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = 'source_oltp'"
                )
            ).fetchall()
        }
        assert {"customers", "products", "orders", "order_items", "payments", "events"}.issubset(
            tables
        )
