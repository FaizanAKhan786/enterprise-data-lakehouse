"""Deploy or validate Snowflake DDL scripts in deterministic execution order."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

DDL_EXECUTION_ORDER = [
    "01_warehouses_databases_schemas.sql",
    "02_stages_storage_integration_copy.sql",
    "03_roles_rbac_secure_views.sql",
    "04_snowpipe.sql",
    "05_streams_and_tasks.sql",
    "06_dynamic_tables.sql",
    "07_time_travel_and_clones.sql",
]


def split_sql_statements(sql_text: str) -> list[str]:
    """Split SQL text into executable statements, stripping standalone line comments."""
    cleaned_lines = [
        line for line in sql_text.splitlines() if not line.strip().startswith("--")
    ]
    raw_chunks = "\n".join(cleaned_lines).split(";")
    return [chunk.strip() for chunk in raw_chunks if chunk.strip()]


def collect_ddl_bundle(snowflake_dir: Path) -> list[tuple[str, list[str]]]:
    """Read and validate ordered Snowflake DDL files from disk."""
    bundle: list[tuple[str, list[str]]] = []
    for filename in DDL_EXECUTION_ORDER:
        file_path = snowflake_dir / filename
        if not file_path.exists():
            raise FileNotFoundError(f"Missing Snowflake DDL script: {file_path}")
        statements = split_sql_statements(file_path.read_text(encoding="utf-8"))
        if not statements:
            raise ValueError(f"Snowflake DDL script has zero executable statements: {file_path}")
        bundle.append((filename, statements))
    return bundle


def deploy_snowflake(snowflake_dir: Path, dry_run: bool = True) -> dict[str, int]:
    """Validate DDL scripts in dry-run mode or execute against live Snowflake."""
    bundle = collect_ddl_bundle(snowflake_dir)
    summary: dict[str, int] = {}

    if dry_run:
        for filename, statements in bundle:
            summary[filename] = len(statements)
        return summary

    required_env = ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD")
    missing = [key for key in required_env if not os.environ.get(key)]
    if missing:
        raise RuntimeError(
            "Live Snowflake execution requested, but credentials are not configured: "
            + ", ".join(missing)
        )

    try:
        import snowflake.connector  # type: ignore[import-not-found]
    except ImportError as exc:
        raise RuntimeError(
            "snowflake-connector-python is not installed in the active environment."
        ) from exc

    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.environ.get("SNOWFLAKE_ROLE", "SYSADMIN"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "TRANSFORM_WH"),
    )
    try:
        with conn.cursor() as cursor:
            for filename, statements in bundle:
                for stmt in statements:
                    cursor.execute(stmt)
                summary[filename] = len(statements)
    finally:
        conn.close()

    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate or deploy Snowflake DDL.")
    parser.add_argument(
        "--snowflake-dir",
        type=Path,
        default=Path(__file__).resolve().parent,
        help="Directory containing ordered Snowflake SQL files.",
    )
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Execute against live Snowflake using environment credentials (defaults to --dry-run).",
    )
    args = parser.parse_args(argv)

    summary = deploy_snowflake(args.snowflake_dir, dry_run=not args.execute)
    mode = "LIVE_EXECUTION" if args.execute else "DRY_RUN_VALIDATED"
    for filename, stmt_count in summary.items():
        print(f"[{mode}] {filename}: {stmt_count} statements")
    return 0


if __name__ == "__main__":
    sys.exit(main())
