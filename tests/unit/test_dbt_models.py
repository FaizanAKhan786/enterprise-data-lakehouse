"""Unit tests validating the expanded dbt project, cross-DB macros, seeds, snapshots, and tests."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest
import yaml


@pytest.mark.unit
def test_dbt_parse_builds_valid_manifest_with_40_plus_tests_macros_and_snapshots() -> None:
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
    expected_models = {
        # 15 Staging models
        "stg_customers",
        "stg_products",
        "stg_orders",
        "stg_order_items",
        "stg_payments",
        "stg_events",
        "stg_refunds",
        "stg_returns",
        "stg_inventory",
        "stg_stores",
        "stg_suppliers",
        "stg_employees",
        "stg_campaigns",
        "stg_shipping",
        "stg_fx_rates",
        # 3 Intermediate models
        "int_order_financials_usd",
        "int_customer_order_history",
        "int_inventory_valuation",
        # 9 Dimensions (incl. SCD2 + fallback store + payment method dim)
        "dim_customers",
        "dim_customers_scd2",
        "dim_products",
        "dim_suppliers",
        "dim_date",
        "dim_stores",
        "dim_locations",
        "dim_employees",
        "dim_payment_methods",
        # 8 Facts
        "fact_orders",
        "fact_order_items",
        "fact_payments",
        "fact_returns",
        "fact_inventory_snapshots",
        "fact_customer_activity",
        "fact_shipping",
        "fact_marketing_attribution",
    }
    assert expected_models.issubset(model_names), (
        f"Missing models: {expected_models - model_names}"
    )

    snapshot_names = {
        node["name"]
        for node in manifest["nodes"].values()
        if node.get("resource_type") == "snapshot"
    }
    assert "snap_customers" in snapshot_names

    seed_names = {
        node["name"]
        for node in manifest["nodes"].values()
        if node.get("resource_type") == "seed"
    }
    assert {"currency_codes", "country_tax_rates"}.issubset(seed_names)

    test_nodes = [
        node for node in manifest["nodes"].values() if node.get("resource_type") == "test"
    ]
    assert len(test_nodes) >= 40, f"Expected >= 40 dbt tests, found {len(test_nodes)}"

    test_names = {node["name"] for node in test_nodes}
    assert "assert_fact_orders_non_negative_revenue" in test_names
    assert "assert_fact_orders_reconciles_with_staging" in test_names
    assert "assert_fact_order_items_reconciles_with_orders" in test_names
    assert "assert_gold_revenue_parity_with_fact_orders" in test_names
    assert "assert_scd2_single_current_row_per_customer" in test_names
    assert "assert_payment_reconciliation_within_tolerance" in test_names

    test_metadata_types = {
        node.get("test_metadata", {}).get("name")
        for node in test_nodes
        if "test_metadata" in node
    }
    assert {
        "unique",
        "not_null",
        "relationships",
        "accepted_values",
        "no_overlapping_scd_intervals",
        "non_negative_amount",
    }.issubset(test_metadata_types)

    sources = list(manifest["sources"].values())
    assert len(sources) >= 19
    freshness_tables = {
        src["name"] for src in sources if src.get("freshness") and src["freshness"].get("error_after")
    }
    assert {
        "stg_customers",
        "stg_products",
        "stg_orders",
        "stg_order_items",
        "stg_payments",
        "stg_events",
        "stg_refunds",
        "stg_returns",
    }.issubset(freshness_tables)


@pytest.mark.unit
def test_profiles_and_cross_db_macros_support_postgres_and_snowflake() -> None:
    profiles = yaml.safe_load(Path("dbt_project/profiles.yml").read_text(encoding="utf-8"))
    outputs = profiles["enterprise_lakehouse"]["outputs"]
    assert outputs["dev"]["type"] == "postgres"
    assert outputs["snowflake"]["type"] == "snowflake"

    macros_text = Path("dbt_project/macros/cross_db_macros.sql").read_text(encoding="utf-8")
    for macro_name in (
        "postgres__sum_if",
        "default__sum_if",
        "postgres__cast_timestamp",
        "snowflake__cast_timestamp",
        "default__date_to_key",
        "snowflake__date_to_key",
        "postgres__generate_date_spine",
        "snowflake__generate_date_spine",
        "surrogate_key",
    ):
        assert macro_name in macros_text
