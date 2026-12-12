"""Unit tests validating the dbt-postgres project manifest, models, tests, and SQL queries."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.unit
def test_dbt_parse_builds_valid_manifest_with_models_tests_and_freshness() -> None:
    dbt_bin = Path(sys.executable).parent / ("dbt.exe" if sys.platform == "win32" else "dbt")
    cmd = [
        str(dbt_bin if dbt_bin.exists() else "dbt"),
        "parse",
        "--project-dir",
        "dbt_project",
        "--profiles-dir",
        "dbt_project",
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    assert proc.returncode == 0, f"dbt parse failed:\n{proc.stdout}\n{proc.stderr}"

    manifest_path = Path("dbt_project/target/manifest.json")
    assert manifest_path.exists()
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    model_names = {
        node["name"]
        for node in manifest["nodes"].values()
        if node.get("resource_type") == "model"
    }
    assert model_names == {
        "stg_customers",
        "stg_products",
        "stg_orders",
        "stg_order_items",
        "stg_payments",
        "dim_customers",
        "dim_products",
        "dim_date",
        "fact_orders",
    }

    test_nodes = [
        node for node in manifest["nodes"].values() if node.get("resource_type") == "test"
    ]
    test_names = {node["name"] for node in test_nodes}
    assert len(test_nodes) >= 18
    assert "assert_fact_orders_non_negative_revenue" in test_names
    assert "assert_fact_orders_reconciles_with_staging" in test_names

    # Verify schema tests cover unique, not_null, relationships, accepted_values
    test_metadata_types = {
        node.get("test_metadata", {}).get("name")
        for node in test_nodes
        if "test_metadata" in node
    }
    assert {"unique", "not_null", "relationships", "accepted_values"}.issubset(
        test_metadata_types
    )

    # Verify source freshness is configured on staging sources
    sources = list(manifest["sources"].values())
    assert len(sources) == 9
    freshness_tables = {
        src["name"] for src in sources if src.get("loaded_at_field") == "updated_at"
    }
    assert freshness_tables == {
        "stg_customers",
        "stg_products",
        "stg_orders",
        "stg_order_items",
        "stg_payments",
    }


@pytest.mark.unit
def test_analytical_reporting_queries_present_and_well_formed() -> None:
    sql_dir = Path("sql/analytics")
    queries = sorted(sql_dir.glob("*.sql"))
    assert len(queries) == 4
    expected_refs = {
        "01_cohort_retention_and_ltv.sql": ("dim_customers", "fact_orders"),
        "02_category_pareto_and_margin.sql": ("dim_products",),
        "03_daily_revenue_rolling_avg.sql": ("dim_date", "fact_orders"),
        "04_payment_reconciliation_exceptions.sql": ("fact_orders", "dim_customers"),
    }
    for sql_file in queries:
        text = sql_file.read_text(encoding="utf-8")
        assert "select" in text.lower()
        for ref_table in expected_refs[sql_file.name]:
            assert ref_table in text
