"""Initialize and verify PostgreSQL schemas and operational/audit tables."""

from __future__ import annotations

import argparse
import time
from pathlib import Path

import psycopg

from config import configure_logging, get_logger, get_settings

EXPECTED_TABLES: dict[str, tuple[str, ...]] = {
    "raw_src": ("customers", "products", "orders", "order_items", "payments", "events"),
    "etl_audit": ("etl_watermarks", "pipeline_runs", "data_quality_checks"),
}
EXPECTED_SCHEMAS = ("raw_src", "analytics_dw", "etl_audit")


def wait_for_postgres(dsn: str, max_attempts: int = 15, delay_seconds: float = 2.0) -> None:
    """Wait until PostgreSQL accepts connections."""
    logger = get_logger(__name__)
    last_error: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            with psycopg.connect(dsn, connect_timeout=3) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1;")
                    cur.fetchone()
            logger.info("postgres_connection_verified", attempt=attempt)
            return
        except psycopg.Error as exc:
            last_error = exc
            logger.warning(
                "postgres_connection_retry",
                attempt=attempt,
                max_attempts=max_attempts,
                error=str(exc),
            )
            if attempt < max_attempts:
                time.sleep(delay_seconds)
    raise RuntimeError(f"PostgreSQL unavailable after {max_attempts} attempts: {last_error}")


def apply_init_sql(dsn: str, sql_path: Path) -> None:
    """Apply the idempotent schema initialization SQL script."""
    logger = get_logger(__name__)
    if not sql_path.exists():
        raise FileNotFoundError(f"Initialization SQL file not found: {sql_path}")
    sql_text = sql_path.read_text(encoding="utf-8")
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(sql_text)
        conn.commit()
    logger.info("postgres_init_sql_applied", sql_path=str(sql_path))


def verify_database_objects(dsn: str) -> dict[str, int]:
    """Verify required schemas and tables exist and return row counts for raw_src tables."""
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT schema_name
                FROM information_schema.schemata
                WHERE schema_name = ANY(%s)
                """,
                (list(EXPECTED_SCHEMAS),),
            )
            found_schemas = {row[0] for row in cur.fetchall()}
            missing_schemas = set(EXPECTED_SCHEMAS) - found_schemas
            if missing_schemas:
                raise RuntimeError(f"Missing required PostgreSQL schemas: {sorted(missing_schemas)}")

            counts: dict[str, int] = {}
            for schema, tables in EXPECTED_TABLES.items():
                cur.execute(
                    """
                    SELECT table_name
                    FROM information_schema.tables
                    WHERE table_schema = %s AND table_name = ANY(%s)
                    """,
                    (schema, list(tables)),
                )
                found_tables = {row[0] for row in cur.fetchall()}
                missing_tables = set(tables) - found_tables
                if missing_tables:
                    raise RuntimeError(
                        f"Missing tables in schema {schema}: {sorted(missing_tables)}"
                    )
                for table in tables:
                    cur.execute(f"SELECT COUNT(*) FROM {schema}.{table};")
                    counts[f"{schema}.{table}"] = int(cur.fetchone()[0])
            return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Initialize and verify Lakehouse PostgreSQL DB.")
    parser.add_argument(
        "--check-only",
        action="store_true",
        help="Only verify connectivity and required objects without running init SQL.",
    )
    parser.add_argument(
        "--sql-path",
        type=Path,
        default=Path("sql/init/01_init_schemas_and_tables.sql"),
        help="Path to PostgreSQL init SQL script.",
    )
    args = parser.parse_args()

    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    logger = get_logger(__name__)

    wait_for_postgres(settings.postgres_dsn)
    if not args.check_only:
        apply_init_sql(settings.postgres_dsn, args.sql_path)

    counts = verify_database_objects(settings.postgres_dsn)
    logger.info("postgres_verification_complete", table_counts=counts)


if __name__ == "__main__":
    main()
