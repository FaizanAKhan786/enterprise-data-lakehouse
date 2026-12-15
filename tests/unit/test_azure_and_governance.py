"""Unit tests validating Azure Data Factory JSONs, Databricks bundle, and governance specs."""

from __future__ import annotations

import ast
import csv
import json
from pathlib import Path

import pytest
import yaml


@pytest.mark.unit
def test_adf_artifacts_valid_json_and_metadata_driven_structure() -> None:
    adf_root = Path("azure/adf")
    json_files = list(adf_root.rglob("*.json"))
    assert len(json_files) >= 13

    for jf in json_files:
        parsed = json.loads(jf.read_text(encoding="utf-8"))
        assert isinstance(parsed, dict)

    master = json.loads(
        (adf_root / "pipelines" / "pl_master_orchestration.json").read_text(encoding="utf-8")
    )
    activity_types = {a["type"] for a in master["properties"]["activities"]}
    assert {"Lookup", "Filter", "ForEach", "ExecutePipeline"}.issubset(activity_types)

    child = json.loads(
        (adf_root / "pipelines" / "pl_ingest_source_to_raw.json").read_text(encoding="utf-8")
    )
    child_types = {a["type"] for a in child["properties"]["activities"]}
    assert {"Lookup", "Copy", "GetMetadata", "IfCondition"}.issubset(child_types)

    kv_ls = json.loads((adf_root / "linked_services" / "ls_postgres_source.json").read_text(encoding="utf-8"))
    assert kv_ls["properties"]["typeProperties"]["password"]["type"] == "AzureKeyVaultSecret"

    source_cfg = json.loads((adf_root / "metadata" / "source_config.json").read_text(encoding="utf-8"))
    assert set(source_cfg["adls_zones"].keys()) == {
        "raw",
        "bronze",
        "silver",
        "gold",
        "quarantine",
        "archive",
    }
    assert len(source_cfg["sources"]) >= 8


@pytest.mark.unit
def test_databricks_bundle_notebooks_and_lakeflow_syntax() -> None:
    bundle = yaml.safe_load(Path("databricks/databricks.yml").read_text(encoding="utf-8"))
    assert bundle["bundle"]["name"] == "enterprise_retail_lakehouse"
    assert set(bundle["targets"].keys()) == {"dev", "test", "prod"}

    job_json = json.loads(
        Path("databricks/jobs/lakehouse_medallion_job.json").read_text(encoding="utf-8")
    )
    assert len(job_json["tasks"]) == 3

    for py_file in [
        *Path("databricks/notebooks").glob("*.py"),
        Path("databricks/lakeflow_sdp_pipeline.py"),
    ]:
        ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))


@pytest.mark.unit
def test_unity_catalog_governance_and_contracts() -> None:
    uc_sql_files = sorted(Path("governance/unity_catalog").glob("*.sql"))
    assert len(uc_sql_files) == 3

    rbac_sql = (Path("governance/unity_catalog") / "02_rbac_row_filters_column_masking.sql").read_text(
        encoding="utf-8"
    )
    assert "SET MASK" in rbac_sql
    assert "SET ROW FILTER" in rbac_sql

    contracts = yaml.safe_load(Path("governance/data_contracts.yaml").read_text(encoding="utf-8"))
    assert {"customers", "orders", "payments"}.issubset(contracts["contracts"].keys())

    with Path("governance/access_matrix.csv").open("r", encoding="utf-8") as f:
        roles = list(csv.DictReader(f))
    assert len(roles) >= 5

    with Path("governance/data_dictionary.csv").open("r", encoding="utf-8") as f:
        entries = list(csv.DictReader(f))
    assert len(entries) >= 10
    assert Path("governance/business_glossary.md").exists()
