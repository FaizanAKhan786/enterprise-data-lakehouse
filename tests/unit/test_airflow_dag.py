"""Unit tests for Day 4 Airflow DAG structure, warehouse loader, and E2E orchestration."""

from __future__ import annotations

import ast
import importlib.util
import json
import sys
import types
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from scripts.generate_dataset import generate_dataset
from scripts.load_warehouse import WAREHOUSE_TABLE_SPECS, build_upsert_sql
from scripts.orchestrate_e2e import build_deterministic_run_id, run_local_dag_pipeline
from spark_jobs.session import build_spark_session


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = build_spark_session(app_name="Day4OrchestrationTests", master="local[2]", shuffle_partitions=2)
    yield session
    session.stop()


def _load_dag_with_airflow_harness(dag_path: Path) -> tuple[object, dict[str, object]]:
    """Load the Airflow DAG module using real Airflow if installed, or a structural test shim."""
    try:
        from airflow.models import DagBag  # type: ignore[import-untyped]

        bag = DagBag(dag_folder=str(dag_path.parent), include_examples=False)
        assert not bag.import_errors, f"Airflow DagBag import errors: {bag.import_errors}"
        dag = bag.get_dag("enterprise_lakehouse_etl")
        assert dag is not None
        return dag, {t.task_id: t for t in dag.tasks}
    except (ImportError, AttributeError):
        pass

    captured: dict[str, object] = {}

    class FakeParam:
        def __init__(self, default, **kwargs):
            self.default = default
            self.kwargs = kwargs

    class FakeOperator:
        def __init__(self, task_id: str, python_callable, **kwargs):
            self.task_id = task_id
            self.python_callable = python_callable
            self.downstream: list[str] = []
            self.upstream: list[str] = []
            dag_obj = captured.get("dag")
            if dag_obj is not None:
                dag_obj.tasks[task_id] = self

        def __rshift__(self, other):
            self.downstream.append(other.task_id)
            other.upstream.append(self.task_id)
            return other

    class FakeDAG:
        def __init__(self, dag_id: str, **kwargs):
            self.dag_id = dag_id
            self.kwargs = kwargs
            self.tasks: dict[str, FakeOperator] = {}

        def __enter__(self):
            captured["dag"] = self
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

    fake_airflow = types.ModuleType("airflow")
    fake_airflow.DAG = FakeDAG  # type: ignore[attr-defined]
    fake_models = types.ModuleType("airflow.models")
    fake_param = types.ModuleType("airflow.models.param")
    fake_param.Param = FakeParam  # type: ignore[attr-defined]
    fake_ops = types.ModuleType("airflow.operators")
    fake_py = types.ModuleType("airflow.operators.python")
    fake_py.PythonOperator = FakeOperator  # type: ignore[attr-defined]

    saved = {
        k: sys.modules.get(k)
        for k in (
            "airflow",
            "airflow.models",
            "airflow.models.param",
            "airflow.operators",
            "airflow.operators.python",
        )
    }
    sys.modules["airflow"] = fake_airflow
    sys.modules["airflow.models"] = fake_models
    sys.modules["airflow.models.param"] = fake_param
    sys.modules["airflow.operators"] = fake_ops
    sys.modules["airflow.operators.python"] = fake_py
    try:
        spec = importlib.util.spec_from_file_location("test_lakehouse_dag", dag_path)
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod.dag, mod.dag.tasks
    finally:
        for name, old in saved.items():
            if old is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = old


@pytest.mark.unit
def test_airflow_dag_syntax_schedule_retries_and_dependencies() -> None:
    dag_path = Path("airflow/dags/lakehouse_etl_dag.py")
    ast.parse(dag_path.read_text(encoding="utf-8"), filename=str(dag_path))

    dag, tasks = _load_dag_with_airflow_harness(dag_path)
    assert dag.dag_id == "enterprise_lakehouse_etl"
    if hasattr(dag, "kwargs"):
        assert dag.kwargs["schedule"] == "0 9 * * *"
        assert dag.kwargs["catchup"] is False
        assert dag.kwargs["max_active_runs"] == 1
        assert dag.kwargs["default_args"]["retries"] == 2
    else:
        assert dag.catchup is False
        assert dag.max_active_runs == 1

    expected_order = [
        "preflight_check",
        "incremental_ingestion",
        "bronze_delta_load",
        "silver_delta_transform",
        "gold_delta_aggregate",
        "warehouse_load",
        "dbt_build",
        "data_quality_gate",
    ]
    assert list(tasks.keys()) == expected_order

    for idx in range(len(expected_order) - 1):
        curr = tasks[expected_order[idx]]
        nxt = tasks[expected_order[idx + 1]]
        if hasattr(curr, "downstream"):
            assert nxt.task_id in curr.downstream
        else:
            assert nxt.task_id in curr.downstream_task_ids


@pytest.mark.unit
def test_warehouse_upsert_sql_and_deterministic_run_id() -> None:
    for spec in WAREHOUSE_TABLE_SPECS:
        sql = build_upsert_sql("analytics_dw", spec)
        assert f"INSERT INTO analytics_dw.{spec.pg_table}" in sql
        assert f"ON CONFLICT ({', '.join(spec.primary_keys)}) DO UPDATE SET" in sql

    r1 = build_deterministic_run_id(
        logical_date="2026-12-12T09:00:00+00:00",
        dag_run_id="manual__2026-12-12T09:00:00+00:00",
    )
    r2 = build_deterministic_run_id(
        logical_date="2026-12-12T09:00:00+00:00",
        dag_run_id="manual__2026-12-12T09:00:00+00:00",
    )
    assert r1 == r2
    assert r1.startswith("af_manual__2026-12-12")


@pytest.mark.unit
def test_e2e_dag_orchestration_and_backfill_rerun_idempotency(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    src_dir = tmp_path / "raw"
    land_dir = tmp_path / "landing"
    bronze_dir = tmp_path / "bronze"
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"
    ckpt_dir = tmp_path / "checkpoints"
    staging_dir = tmp_path / "warehouse_staging"

    manifest = generate_dataset(output_dir=src_dir, total_scale=240, seed=42)

    run1 = run_local_dag_pipeline(
        source_mode="files",
        source_dir=src_dir,
        landing_dir=land_dir,
        bronze_dir=bronze_dir,
        silver_dir=silver_dir,
        gold_dir=gold_dir,
        checkpoint_dir=ckpt_dir,
        postgres_dsn=None,
        staging_export_dir=staging_dir,
        logical_date="2026-12-12",
        spark=spark,
    )
    assert run1["status"] == "success"
    assert [t["task_id"] for t in run1["tasks"]] == [
        "preflight_check",
        "incremental_ingestion",
        "bronze_delta_load",
        "silver_delta_transform",
        "gold_delta_aggregate",
        "warehouse_load",
        "data_quality_gate",
    ]

    staged_orders = [
        json.loads(line)
        for line in (staging_dir / "stg_orders.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    assert len(staged_orders) == manifest["counts"]["orders"]

    # Safe backfill / rerun for same logical_date -> zero duplicates
    run2 = run_local_dag_pipeline(
        source_mode="files",
        source_dir=src_dir,
        landing_dir=land_dir,
        bronze_dir=bronze_dir,
        silver_dir=silver_dir,
        gold_dir=gold_dir,
        checkpoint_dir=ckpt_dir,
        postgres_dsn=None,
        staging_export_dir=staging_dir,
        logical_date="2026-12-12",
        spark=spark,
    )
    assert run2["status"] == "success"
    ingest_output = run2["tasks"][1]["output"]
    assert ingest_output["total_new_or_updated"] == 0

    staged_orders_after = [
        json.loads(line)
        for line in (staging_dir / "stg_orders.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    assert len(staged_orders_after) == manifest["counts"]["orders"]
