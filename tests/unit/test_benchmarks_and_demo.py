"""Unit tests for benchmark runner, chart generator, and live late-refund reconciliation demo."""

from __future__ import annotations

from pathlib import Path

import pytest

from benchmarks.generate_charts import generate_benchmark_charts
from benchmarks.run_benchmarks import run_all_benchmarks


@pytest.mark.unit
def test_benchmarks_and_late_refund_demo_produce_real_outputs_and_charts(tmp_path: Path) -> None:
    out_dir = tmp_path / "bench_results"
    charts_dir = tmp_path / "charts"

    payload = run_all_benchmarks(output_dir=out_dir, scales=[10_000])
    assert (out_dir / "benchmark_results.csv").exists()
    assert (out_dir / "benchmark_results.json").exists()
    assert (out_dir / "late_refund_demo.json").exists()
    assert (out_dir / "spark_execution_plans.txt").exists()

    demo = payload["late_refund_and_customer_update_demo"]
    assert demo["phase2_customer_rows"] == 1
    assert demo["phase2_city"] == "Austin"
    assert demo["gross_order_revenue_usd"] == 250.0
    assert demo["delayed_refund_usd"] == 75.0
    assert demo["net_cash_settled_usd"] == 175.0
    assert demo["reconciliation_variance"] == 0.0
    assert demo["double_counted_on_replay"] is False

    charts = generate_benchmark_charts(
        results_csv=out_dir / "benchmark_results.csv",
        output_dir=charts_dir,
    )
    assert len(charts) == 2
    assert all(c.exists() and c.stat().st_size > 1000 for c in charts)
