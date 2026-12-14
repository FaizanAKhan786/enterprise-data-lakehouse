"""Generate PNG visualization charts from measured benchmark CSV results."""

from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt


def generate_benchmark_charts(
    results_csv: Path = Path("benchmarks/results/benchmark_results.csv"),
    output_dir: Path = Path("docs/screenshots"),
) -> list[Path]:
    """Create reproducible matplotlib PNG charts from real measured benchmark outputs."""
    df = pd.read_csv(results_csv)
    output_dir.mkdir(parents=True, exist_ok=True)
    generated: list[Path] = []

    # Chart 1: Scale Throughput (10K vs 100K vs 1M)
    scale_df = df[df["suite"] == "scale_throughput"].copy()
    if not scale_df.empty:
        pivot = scale_df.pivot(index="scale_records", columns="mode", values="elapsed_sec")
        ax = pivot.plot(kind="bar", figsize=(9, 4.8), rot=0)
        ax.set_title("DuckDB Analytical Query Latency Across Scales (10K / 100K / 1M)")
        ax.set_xlabel("Order Record Count")
        ax.set_ylabel("Elapsed Time (seconds)")
        ax.grid(axis="y", linestyle="--", alpha=0.4)
        plt.tight_layout()
        p1 = output_dir / "benchmark_scaling_latency.png"
        plt.savefig(p1, dpi=140)
        plt.close()
        generated.append(p1)

    # Chart 2: Spark & Delta Optimizations Comparison
    spark_df = df[df["suite"].isin(["spark_optimization", "delta_optimization", "warehouse_loader"])].copy()
    if not spark_df.empty:
        spark_df["label"] = spark_df["benchmark"] + "\n(" + spark_df["mode"] + ")"
        fig, ax = plt.subplots(figsize=(10, 5.4))
        ax.barh(spark_df["label"], spark_df["elapsed_sec"], color="#2563eb")
        ax.set_title("Measured PySpark, Delta Lake & Warehouse Loader Latencies (100K Records)")
        ax.set_xlabel("Elapsed Time (seconds)")
        ax.invert_yaxis()
        ax.grid(axis="x", linestyle="--", alpha=0.4)
        plt.tight_layout()
        p2 = output_dir / "benchmark_spark_optimizations.png"
        plt.savefig(p2, dpi=140)
        plt.close()
        generated.append(p2)

    return generated


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate benchmark PNG charts.")
    parser.add_argument("--results-csv", type=Path, default=Path("benchmarks/results/benchmark_results.csv"))
    parser.add_argument("--output-dir", type=Path, default=Path("docs/screenshots"))
    args = parser.parse_args()
    charts = generate_benchmark_charts(results_csv=args.results_csv, output_dir=args.output_dir)
    for chart in charts:
        print(f"Generated chart: {chart}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
