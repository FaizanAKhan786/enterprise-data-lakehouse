"""Unit tests for Streamlit app UI execution, CLI entrypoints, DB initializer mocks, and Snowflake deployer."""

from __future__ import annotations

import sys
import types
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from benchmarks.generate_charts import main as charts_main
from ingestion.adapters import ParquetSourceAdapter, PostgresSourceAdapter
from ingestion.cli import main as ingestion_cli_main
from ingestion.exceptions import SourceConnectionError
from ingestion.watermarks import PostgresWatermarkStore, WatermarkState
from scripts.generate_dataset import generate_dataset
from scripts.init_db import apply_init_sql, verify_database_objects, wait_for_postgres
from scripts.init_db import main as init_db_main
from scripts.orchestrate_e2e import build_deterministic_run_id, run_with_retries
from snowflake.deploy_snowflake import collect_ddl_bundle, deploy_snowflake
from snowflake.deploy_snowflake import main as snowflake_main
from spark_jobs.cli import main as spark_cli_main


class _FakeCursor:
    def __init__(self, responses: list[list[tuple[Any, ...]]] | None = None) -> None:
        self.executed: list[str] = []
        self._responses = list(responses or [])
        self._current: list[tuple[Any, ...]] = []

    def __enter__(self) -> _FakeCursor:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        self.executed.append(sql)
        if self._responses:
            self._current = self._responses.pop(0)

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._current[0] if self._current else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._current


class _FakeConn:
    def __init__(self, cursor: _FakeCursor) -> None:
        self._cursor = cursor
        self.committed = False
        self.closed = False

    def __enter__(self) -> _FakeConn:
        return self

    def __exit__(self, *args: object) -> None:
        self.closed = True

    def cursor(self) -> _FakeCursor:
        return self._cursor

    def commit(self) -> None:
        self.committed = True

    def close(self) -> None:
        self.closed = True


@pytest.mark.unit
def test_streamlit_dashboard_renders_all_metrics_and_tabs_via_apptest() -> None:
    from streamlit.testing.v1 import AppTest

    at = AppTest.from_file(str(Path("dashboard/app.py").resolve()), default_timeout=20)
    at.run()
    assert not at.exception
    assert len(at.metric) >= 6
    assert len(at.tabs) == 6
    assert "Enterprise Retail Data Lakehouse" in at.title[0].value


@pytest.mark.unit
def test_snowflake_deployer_cli_and_mocked_live_execution(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    bundle = collect_ddl_bundle(Path("snowflake"))
    assert len(bundle) == 7

    assert snowflake_main(["--snowflake-dir", "snowflake"]) == 0

    for var in ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD"):
        monkeypatch.delenv(var, raising=False)
    with pytest.raises(RuntimeError, match="credentials are not configured"):
        deploy_snowflake(Path("snowflake"), dry_run=False)

    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "acc")
    monkeypatch.setenv("SNOWFLAKE_USER", "usr")
    monkeypatch.setenv("SNOWFLAKE_PASSWORD", "pwd")

    fake_cur = _FakeCursor()
    fake_conn = _FakeConn(fake_cur)
    fake_sf = types.ModuleType("snowflake")
    fake_sf_conn = types.ModuleType("snowflake.connector")
    fake_sf_conn.connect = lambda **kwargs: fake_conn  # type: ignore[attr-defined]
    fake_sf.connector = fake_sf_conn  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "snowflake", fake_sf)
    monkeypatch.setitem(sys.modules, "snowflake.connector", fake_sf_conn)

    res = deploy_snowflake(Path("snowflake"), dry_run=False)
    assert len(res) == 7
    assert fake_conn.closed is True
    assert len(fake_cur.executed) == sum(res.values())

    with pytest.raises(FileNotFoundError):
        collect_ddl_bundle(tmp_path)


@pytest.mark.unit
def test_ingestion_cli_entrypoint_and_parquet_missing_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    src_dir = tmp_path / "raw"
    land_dir = tmp_path / "land"
    ckpt = tmp_path / "wm.json"
    generate_dataset(output_dir=src_dir, total_scale=120, seed=11)

    monkeypatch.setattr(
        sys,
        "argv",
        [
            "ingestion.cli",
            "--source-dir",
            str(src_dir),
            "--landing-dir",
            str(land_dir),
            "--checkpoint-path",
            str(ckpt),
            "--entities",
            "customers",
            "orders",
            "--disable-postgres-audit",
        ],
    )
    ingestion_cli_main()
    assert (land_dir / "customers" / "records.jsonl").exists()
    assert (land_dir / "orders" / "records.jsonl").exists()

    adapter = ParquetSourceAdapter(source_dir=tmp_path / "missing_dir")
    with pytest.raises(SourceConnectionError):
        adapter.extract("customers")


@pytest.mark.unit
def test_init_db_and_postgres_watermark_mocks(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    import psycopg

    # apply_init_sql missing path + mocked connection
    with pytest.raises(FileNotFoundError):
        apply_init_sql("postgresql://x", tmp_path / "missing.sql")

    sql_file = tmp_path / "init.sql"
    sql_file.write_text("SELECT 1;", encoding="utf-8")
    cur = _FakeCursor()
    conn = _FakeConn(cur)
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: conn)
    apply_init_sql("postgresql://x", sql_file)
    assert conn.committed is True

    # wait_for_postgres succeeds on mock + raises when psycopg.Error repeats
    wait_for_postgres("postgresql://x", max_attempts=1, delay_seconds=0.0)

    def _fail_connect(*a: Any, **kw: Any) -> Any:
        raise psycopg.OperationalError("down")

    monkeypatch.setattr(psycopg, "connect", _fail_connect)
    with pytest.raises(RuntimeError, match="PostgreSQL unavailable"):
        wait_for_postgres("postgresql://x", max_attempts=2, delay_seconds=0.0)

    # verify_database_objects happy path via sequence of mock query responses
    verify_cur = _FakeCursor(
        responses=[
            [("raw_src",), ("analytics_dw",), ("etl_audit",)],
            [("customers",), ("products",), ("orders",), ("order_items",), ("payments",), ("events",)],
            [(1,)], [(2,)], [(3,)], [(4,)], [(5,)], [(6,)],
            [("etl_watermarks",), ("pipeline_runs",), ("data_quality_checks",)],
            [(1,)], [(2,)], [(3,)],
        ]
    )
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: _FakeConn(verify_cur))
    counts = verify_database_objects("postgresql://x")
    assert counts["raw_src.orders"] == 3

    # PostgresWatermarkStore mock roundtrip
    wm_row = (
        "test_pipe",
        "orders",
        "updated_at",
        datetime(2026, 6, 1, 10, 0, tzinfo=UTC),
        "run-0",
        5,
        datetime(2026, 6, 1, 10, 5, tzinfo=UTC),
    )
    wm_cur = _FakeCursor(responses=[[wm_row], []])
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: _FakeConn(wm_cur))
    store = PostgresWatermarkStore("postgresql://x")
    got = store.get_watermark("test_pipe", "orders")
    assert got is not None and got.last_run_id == "run-0"
    store.upsert_watermark(
        WatermarkState(
            pipeline_name="test_pipe",
            entity_name="orders",
            watermark_column="updated_at",
            watermark_value=datetime(2026, 6, 2, tzinfo=UTC),
            last_run_id="run-1",
            records_processed=10,
            updated_at=datetime(2026, 6, 2, tzinfo=UTC),
        )
    )
    assert len(wm_cur.executed) >= 2

    # PostgresSourceAdapter mock extract
    class _PgExtractCur(_FakeCursor):
        description = [types.SimpleNamespace(name="customer_id"), types.SimpleNamespace(name="email")]

        def __init__(self, batches: list[list[tuple[Any, ...]]]) -> None:
            super().__init__()
            self._batches = list(batches)

        def fetchmany(self, size: int = 100) -> list[tuple[Any, ...]]:
            if not self._batches:
                return []
            return self._batches.pop(0)

    ext_cur = _PgExtractCur(batches=[[("cust-1", "a@b.com")], []])
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: _FakeConn(ext_cur))
    pg_adapter = PostgresSourceAdapter(dsn="postgresql://x", schema="raw_src")
    rows = pg_adapter.extract("customers", since=datetime(2026, 6, 1, tzinfo=UTC))
    assert len(rows) == 1 and rows[0]["customer_id"] == "cust-1"


@pytest.mark.unit
def test_orchestrator_retry_helper_and_charts_cli(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    assert build_deterministic_run_id(dag_run_id="manual__2026-12-13").startswith("af_manual")
    assert build_deterministic_run_id(logical_date="2026-12-13").startswith("af_20261213")
    assert build_deterministic_run_id().startswith("e2e_")

    state = {"n": 0}

    def _flaky() -> dict[str, int]:
        state["n"] += 1
        if state["n"] == 1:
            raise ValueError("transient")
        return {"ok": 1}

    summary = run_with_retries(_flaky, task_id="t1", retries=2, delay_seconds=0.0)
    assert summary.status == "success" and summary.attempts == 2

    with pytest.raises(ValueError, match="transient"):
        run_with_retries(lambda: (_ for _ in ()).throw(ValueError("transient")), task_id="t2", retries=0, delay_seconds=0.0)

    csv_file = tmp_path / "bench.csv"
    csv_file.write_text(
        "suite,benchmark,scale_records,mode,elapsed_sec,throughput_rows_per_sec,peak_rss_mb,storage_bytes,reconciled_revenue,notes\n"
        "scale_throughput,10000_parquet_cold_scan,10000,parquet_cold_scan,0.02,500000,140,150000,1000,ok\n"
        "spark_optimization,partition_pruning,100000,pruned,0.2,500000,150,0,1000,ok\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(
        sys,
        "argv",
        ["benchmarks.generate_charts", "--results-csv", str(csv_file), "--output-dir", str(tmp_path / "out")],
    )
    assert charts_main() == 0

    import spark_jobs.cli as spark_cli_mod

    monkeypatch.setattr(
        spark_cli_mod,
        "run_medallion_pipeline",
        lambda **kwargs: {"status": "succeeded", "stage": kwargs["stage"]},
    )
    monkeypatch.setattr(sys, "argv", ["spark_jobs.cli", "--stage", "gold"])
    spark_cli_main()

    import scripts.init_db as init_db_mod

    monkeypatch.setattr(init_db_mod, "wait_for_postgres", lambda *a, **kw: None)
    monkeypatch.setattr(init_db_mod, "apply_init_sql", lambda *a, **kw: None)
    monkeypatch.setattr(init_db_mod, "verify_database_objects", lambda *a, **kw: {"raw_src.orders": 10})
    monkeypatch.setattr(sys, "argv", ["scripts.init_db", "--check-only"])
    init_db_main()
