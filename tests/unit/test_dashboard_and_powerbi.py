"""Unit tests for Power BI semantic model artifacts and Streamlit data loader/filters."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from dashboard.data_loader import (
    compute_executive_kpis,
    filter_orders,
    load_dashboard_dataset,
)


@pytest.mark.unit
def test_powerbi_semantic_model_dax_and_six_report_areas() -> None:
    bim = json.loads(Path("powerbi/model.bim").read_text(encoding="utf-8"))
    tables = {tbl["name"]: tbl for tbl in bim["model"]["tables"]}
    assert {"fact_orders", "dim_customers", "dim_products", "dim_date", "dim_stores"}.issubset(
        tables.keys()
    )
    measure_names = {m["name"] for m in tables["fact_orders"]["measures"]}
    assert {
        "Gross Order Value",
        "Net Recognized Revenue",
        "Total Orders",
        "Average Order Value",
        "Refund Rate %",
    }.issubset(measure_names)
    roles = {r["name"] for r in bim["model"]["roles"]}
    assert {"Regional_EU_Analyst", "Regional_MENA_Analyst"}.issubset(roles)

    dax_text = Path("powerbi/dax/measures_and_rls.dax").read_text(encoding="utf-8")
    assert "TOTALYTD" in dax_text
    assert "DATEADD" in dax_text
    assert "DATESINPERIOD" in dax_text

    pq_text = Path("powerbi/power_query/transform_marts.pq").read_text(encoding="utf-8")
    assert "Snowflake.Databases" in pq_text
    assert "PostgreSQL.Database" in pq_text

    spec_text = Path("powerbi/reports/six_report_areas_spec.md").read_text(encoding="utf-8")
    for page in ("1. Executive KPIs", "2. Revenue", "3. Customer Retention", "4. Profitability", "5. Regional", "6. Pipeline Health"):
        assert page in spec_text


@pytest.mark.unit
def test_dashboard_loader_filters_kpis_and_error_states(tmp_path: Path) -> None:
    # Missing directory -> clean warning + empty DataFrames (error state handling)
    missing = load_dashboard_dataset(
        staging_dir=tmp_path / "no_staging",
        sample_dir=tmp_path / "no_sample",
        audit_log_path=tmp_path / "no_audit.jsonl",
    )
    assert missing.orders.empty
    assert len(missing.warnings) >= 1

    # Sample fallback loads cleanly
    sample = load_dashboard_dataset(
        staging_dir=tmp_path / "no_staging",
        sample_dir=Path("data/sample"),
        audit_log_path=tmp_path / "no_audit.jsonl",
    )
    assert not sample.orders.empty
    assert len(sample.warnings) >= 1  # warns about sample fallback

    # Interactive filters & KPI calculation
    filtered = filter_orders(
        sample.orders,
        start_date=date(2026, 1, 1),
        end_date=date(2026, 12, 31),
        statuses=["completed"],
    )
    assert (filtered["order_status"] == "completed").all()

    empty_filtered = filter_orders(sample.orders, countries=["ZZ_NONEXISTENT"])
    assert empty_filtered.empty
    empty_kpis = compute_executive_kpis(empty_filtered, sample.payments)
    assert empty_kpis["total_orders"] == 0
    assert empty_kpis["net_recognized_revenue"] == 0.0

    kpis = compute_executive_kpis(sample.orders, pd.DataFrame())
    assert kpis["total_orders"] == len(sample.orders)
    assert kpis["gross_order_value"] >= kpis["net_recognized_revenue"]
