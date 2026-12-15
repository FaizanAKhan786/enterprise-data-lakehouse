# Performance Benchmark & Optimization Report

*All figures below are real measured outputs produced by `python -m benchmarks.run_benchmarks --output-dir benchmarks/results --scales 10000 100000 1000000`. Raw artifacts reside in [`benchmarks/results/benchmark_results.csv`](../benchmarks/results/benchmark_results.csv), [`benchmarks/results/benchmark_results.json`](../benchmarks/results/benchmark_results.json), and [`benchmarks/results/spark_execution_plans.txt`](../benchmarks/results/spark_execution_plans.txt).*

## Test Environment & Reproducibility
- **OS & Architecture:** Windows 11 (`Windows-11-10.0.26300-SP0`), 8 logical CPU cores (`i5-10300H`), `7.84 GB` total RAM (`1.0 GB` available at run start), `97.19 GB` free disk
- **Deterministic Seed:** `42`
- **Versions:** Python `3.12.0`, PySpark `3.5.3`, Delta Lake `3.2.1`, DuckDB `2.0.1`, PyArrow `26.0.1`, Pandas `3.1.2`, dbt-core `1.12.8`
- **10M Scale Boundary:** **Skipped intentionally** (`Host physical RAM is ~7.84 GB (<2 GB free); 10M Spark/Parquet run skipped safely to prevent OOM`).

## 1. Multi-Scale Parquet & Materialized Table Throughput (10K / 100K / 1M)

| Scale (Orders) | Parquet Size | Cold Scan (s) | Warm Scan (s) | Materialized Table Query (s) | Warm Throughput (rows/s) | Reconciled Net Revenue ($) |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **10,000** | 158.6 KB | 0.0180 | 0.0037 | 0.0024 | 2,702,703 | $1,874,879.24 |
| **100,000** | 1.34 MB | 0.0133 | 0.0070 | 0.0081 | 14,285,714 | $18,755,522.06 |
| **1,000,000** | 14.01 MB | 0.0460 | 0.0390 | 0.0397 | 25,641,026 | $187,785,792.23 |

![DuckDB Scaling Latency Chart](screenshots/benchmark_scaling_latency.png)

## 2. PySpark, Delta Lake & Warehouse Loader Comparisons (100K Records)

| Optimization / Comparison | Baseline Mode (s) | Optimized / Alternative Mode (s) | Ratio / Architectural Observation |
| :--- | :---: | :---: | :--- |
| **Partition Pruning (`order_month`)** | `full_scan`: `1.1057` | `pruned_single_month`: `0.2139` | **5.17x faster** via `PartitionFilters: [order_month = 2026-06]` |
| **Shuffle & AQE Tuning** | `200 partitions, AQE=off`: `2.3977` | `4 partitions, AQE=on`: `0.7420` | **3.23x faster** by eliminating excessive local shuffle task overhead |
| **Join Strategy (`SMJ` vs `Broadcast`)** | `SortMergeJoin`: `1.2393` | `BroadcastHashJoin`: `1.5420` | At 100K local-mode, broadcast serialization (`+0.30s`) slightly exceeds loopback shuffle; broadcast pays off across multi-node clusters |
| **Delta Z-Order (`customer_id`)** | `before_zorder`: `0.6501` | `after_zorder`: `1.1807` | `OPTIMIZE` took `3.6033s`; on tiny 4-file local partitions, file-skipping metadata adds slight overhead vs multi-GB partitioned tables |
| **Warehouse Loader (`collect` vs `toLocalIterator`)** | `legacy_collect_all`: `1.2205` | `bounded_toLocalIterator_5k`: `1.7985` | Streams 5,000-row chunks per partition to bound driver heap rather than buffering entire tables |

*Liquid Clustering Note:* `delta-spark 3.2.1` supports `OPTIMIZE ... ZORDER BY`; Delta Liquid Clustering (`CLUSTER BY`) requires Databricks Runtime `13.3+` / Delta `3.3+` and is documented cleanly without falsifying local OSS numbers.

![Spark Optimizations Benchmark Chart](screenshots/benchmark_spark_optimizations.png)

## 3. Live Customer Attribute Change & Delayed Refund Demo
Executed via `benchmarks.run_benchmarks::run_late_refund_and_customer_update_demo`:
- **Phase 1:** Customer `cust-demo-1` (`Boston`, `consumer`) places `ord-demo-1` for `$250.00` (captured payment `$250.00`).
- **Phase 2 + Replay:** Customer moves to `Austin` (`vip`) and a delayed partial refund of `$75.00` arrives, followed by an identical replay run.
- **Verified Output ([`benchmarks/results/late_refund_demo.json`](../benchmarks/results/late_refund_demo.json)):**
  - `phase2_customer_rows`: `1` (zero duplicates; `city = Austin`, `segment = vip`)
  - `gross_order_revenue_usd`: `$250.00`
  - `captured_payments_usd`: `$250.00`
  - `delayed_refund_usd`: `$75.00`
  - `net_cash_settled_usd`: `$175.00`
  - `reconciliation_variance`: `$0.00`
  - `double_counted_on_replay`: `false`
