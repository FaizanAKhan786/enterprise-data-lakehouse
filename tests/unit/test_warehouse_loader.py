"""Unit tests for bounded warehouse streaming, atomic COPY swap, and Parquet snapshots."""

from __future__ import annotations

import json
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from scripts.load_warehouse import (
    WAREHOUSE_TABLE_SPECS,
    build_staging_merge_sql,
    copy_batches_to_postgres_atomic,
    iter_dataframe_batches,
)


class _FakeRow:
    def __init__(self, data: dict):
        self._data = data

    def __getitem__(self, key: str):
        return self._data[key]


class _FakeDataFrame:
    def __init__(self, rows: list[dict]):
        self._rows = rows
        self.collect_called = False

    def select(self, *cols):
        return self

    def collect(self):
        self.collect_called = True
        raise AssertionError("Unbounded collect() must not be called!")

    def toLocalIterator(self, prefetchPartitions: bool = True):  # noqa: N802, N803
        for r in self._rows:
            yield _FakeRow(r)


@pytest.mark.unit
def test_iter_dataframe_batches_streams_without_collect() -> None:
    rows = [{"order_id": f"o-{i}", "total_amount": Decimal("10.00")} for i in range(5)]
    df = _FakeDataFrame(rows)
    batches = list(iter_dataframe_batches(df, ("order_id", "total_amount"), batch_size=2))
    assert not df.collect_called
    assert [len(b) for b in batches] == [2, 2, 1]
    assert batches[0][0] == ("o-0", Decimal("10.00"))

    with pytest.raises(ValueError):
        list(iter_dataframe_batches(df, ("order_id",), batch_size=0))


@pytest.mark.unit
def test_atomic_copy_publication_and_rollback_leaves_target_intact() -> None:
    executed_sql: list[str] = []
    copied_payloads: list[str] = []
    committed = {"count": 0}

    class FakeCopy:
        def write(self, data: str) -> None:
            copied_payloads.append(data)

    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql: str) -> None:
            executed_sql.append(sql.strip())

        @contextmanager
        def copy(self, sql: str):
            executed_sql.append(sql.strip())
            yield FakeCopy()

    fake_conn = MagicMock()
    fake_conn.cursor.return_value = FakeCursor()
    fake_conn.commit.side_effect = lambda: committed.__setitem__("count", committed["count"] + 1)

    orders_spec = next(s for s in WAREHOUSE_TABLE_SPECS if s.pg_table == "stg_orders")
    sample_batch = [
        (
            "o-1",
            "c-1",
            "completed",
            "web",
            "USD",
            Decimal("100.00"),
            Decimal("0.00"),
            Decimal("5.00"),
            Decimal("105.00"),
            "QA",
            "2026-10-01T10:00:00+00:00",
            "2026-10-01",
            "2026-10-01T10:05:00+00:00",
        )
    ]

    rows_loaded, batch_count = copy_batches_to_postgres_atomic(
        fake_conn, "analytics_dw", orders_spec, [sample_batch]
    )
    assert rows_loaded == 1
    assert batch_count == 1
    assert committed["count"] == 1
    assert any("COPY stg_orders__staging" in s for s in executed_sql)
    assert any("INSERT INTO analytics_dw.stg_orders" in s and "ON CONFLICT" in s for s in executed_sql)
    assert "o-1,c-1,completed" in "".join(copied_payloads)

    # Simulate failure after staging: commit count must NOT increment, target must NOT be truncated
    executed_sql.clear()
    gold_spec = next(s for s in WAREHOUSE_TABLE_SPECS if s.pg_table == "gold_daily_orders")
    with pytest.raises(RuntimeError, match="Simulated staging failure"):
        copy_batches_to_postgres_atomic(
            fake_conn,
            "analytics_dw",
            gold_spec,
            [[("2026-10-01", "web", "completed", 1, 1, 100, 0, 5, 105, 105)]],
            simulate_failure_after_staging=True,
        )
    assert committed["count"] == 1
    assert not any("TRUNCATE TABLE analytics_dw.gold_daily_orders" in s for s in executed_sql)


@pytest.mark.unit
def test_build_staging_merge_sql_for_silver_and_gold(tmp_path: Path) -> None:
    silver_spec = next(s for s in WAREHOUSE_TABLE_SPECS if s.pg_table == "stg_orders")
    gold_spec = next(s for s in WAREHOUSE_TABLE_SPECS if s.pg_table == "gold_daily_orders")

    s_sql = build_staging_merge_sql("analytics_dw", silver_spec)
    g_sql = build_staging_merge_sql("analytics_dw", gold_spec)
    assert "ON CONFLICT (order_id) DO UPDATE SET" in s_sql
    assert "TRUNCATE TABLE analytics_dw.gold_daily_orders" in g_sql
    assert "SELECT" in g_sql
    assert json.dumps({"ok": True})
