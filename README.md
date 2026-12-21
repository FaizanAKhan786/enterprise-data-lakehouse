# Enterprise Retail Data Lakehouse

[![PR Quality & Unit CI](https://github.com/FaizanAKhan786/enterprise-data-lakehouse/actions/workflows/pr-ci.yml/badge.svg)](https://github.com/FaizanAKhan786/enterprise-data-lakehouse/actions/workflows/pr-ci.yml)
[![PostgreSQL, dbt & Airflow CI](https://github.com/FaizanAKhan786/enterprise-data-lakehouse/actions/workflows/integration-ci.yml/badge.svg)](https://github.com/FaizanAKhan786/enterprise-data-lakehouse/actions/workflows/integration-ci.yml)

End-to-end retail data lakehouse built on PySpark, Delta Lake, PostgreSQL, Apache Airflow, and dbt, with Azure Data Factory, Databricks, Snowflake, Power BI, and Terraform deployment targets.

Source datasets covering 15 retail entities are generated deterministically by `scripts/generate_dataset.py` (CSV, JSONL, Parquet, PostgreSQL `raw_src`, and paginated REST fixtures).

## Architecture

```mermaid
flowchart LR
    SRC["15 Retail Entities\n(CSV, JSONL, Parquet, PostgreSQL, REST API)"] -->|"Incremental Ingestion / Azure Data Factory"| LAND["Landing / ADLS Gen2 raw"]
    LAND -->|"PySpark / Auto Loader"| BRONZE["Bronze Delta Tables\n(_batch_id, _schema_version)"]
    BRONZE -->|"Type Casts, Dedup, SHA-256 PII Masking, MERGE"| SILVER["Silver Delta Tables\n(CDF + Time Travel)"]
    BRONZE -->|"Validation Failures\n(_rejection_reason)"| QUAR["Silver _quarantine"]
    SILVER -->|"Broadcast Joins + AQE"| GOLD["10 Gold Business Delta Tables"]
    SILVER -->|"Bounded toLocalIterator +\nAtomic PG COPY Swap"| PGDW["PostgreSQL analytics_dw"]
    GOLD -->|"Delta Version-Pinned Parquet\nCOPY INTO / Snowpipe"| SF["Snowflake RAW -> MARTS"]
    PGDW -->|"dbt-postgres / dbt-snowflake\n(SCD1, SCD2, 8 Facts, 9 Dims)"| MARTS["Conformed Star Schema"]
    SF --> MARTS
    MARTS -->|"Analytical SQL / TMSL model.bim"| BI["Power BI & Streamlit UI"]
```

### Key Design Tradeoffs

- **Bounded streaming loads (`scripts/load_warehouse.py`)**: Streams Spark partitions via `toLocalIterator` in 5,000-row chunks into session-scoped PostgreSQL `TEMP TABLE` staging and swaps targets inside a single transaction, keeping driver heap bounded and preserving live BI tables if a refresh aborts.
- **Version-pinned Snowflake exports (`scripts/load_warehouse.py` + `snowflake/`)**: Exports consistent Delta table snapshots to Parquet rather than coupling Databricks directly to Snowflake compute, letting `COPY INTO` or Snowpipe load idempotently without dirty reads.
- **Cross-database dbt macros (`dbt_project/macros/cross_db_macros.sql`)**: Adapter-dispatched macros resolve dialect differences (`FILTER (WHERE ...)` vs `CASE WHEN`, timestamp diffs, surrogate keys) so the same staging, SCD Type 2 snapshot, and 8-fact/9-dim star schema compile on both `dbt-postgres` and `dbt-snowflake`.
- **Executable governance contracts (`governance/validator.py`)**: Validates `governance/data_contracts.yaml` and `governance/data_dictionary.csv` directly against Pydantic entity models and sample data invariants via `lakehouse-audit --validate-contracts`.

See [docs/architecture.md](docs/architecture.md) and [docs/data_lineage_and_erd.md](docs/data_lineage_and_erd.md) for table contracts and star-schema ERD diagrams.

## Repository Layout

```text
enterprise-data-lakehouse/
├── airflow/dags/          # Airflow DAG (enterprise_lakehouse_etl) and container image
├── azure/adf/             # Metadata-driven ADF linked services, datasets, pipelines, triggers
├── benchmarks/            # 10K/100K/1M throughput, Spark tuning, and late-refund benchmarks
├── config/                # Pydantic settings and structured logging configuration
├── dashboard/             # 6-tab Streamlit + DuckDB analytics dashboard
├── databricks/            # Databricks Asset Bundle, notebooks, and Lakeflow SDP definition
├── dbt_project/           # Cross-DB dbt project (postgres + snowflake targets, 8 facts, 9 dims, snap_customers)
├── docs/                  # Architecture, lineage/ERD, performance benchmarks, cost controls, runbooks
├── governance/            # Unity Catalog SQL (RBAC, row filters, masking), data contracts + validator, dictionary
├── ingestion/             # CSV/JSONL/Parquet/PostgreSQL/REST adapters, schemas, watermarks
├── monitoring/            # Pipeline run audit log, freshness checks, order-level reconciliation, CLI
├── powerbi/               # TMSL model.bim semantic model, DAX measures + RLS, Power Query M, report specs
├── scripts/               # Dataset generator, DB init, atomic PostgreSQL loader, E2E runner, UI screenshot capture
├── snowflake/             # Snowflake DDL scripts (warehouses, RBAC, COPY INTO, Snowpipe, Dynamic Tables)
├── spark_jobs/            # PySpark + Delta Lake Bronze, Silver (quarantine/PII/MERGE), and Gold jobs
├── sql/                   # PostgreSQL DDL init scripts and 52 analytical SQL queries
├── terraform/             # Reusable modules and dev/test/prod stacks for Azure and Snowflake
└── tests/                 # Unit tests and PostgreSQL integration suite
```

## Quick Start

### Windows (PowerShell 5.1)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[spark,dbt,dashboard,benchmarks,dev]"

# Generate 15-entity retail dataset and run the local medallion pipeline
lakehouse-generate --output-dir data/raw --scale 10000 --include-extended --export-parquet
python -m scripts.orchestrate_e2e --source-mode files --skip-postgres
lakehouse-audit --validate-contracts --data-dir data/sample --fail-on-error

# Launch the analytics dashboard (http://localhost:8501)
streamlit run dashboard/app.py
```

### Linux / Docker Compose (PostgreSQL + Airflow)

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[spark,dbt,dashboard,benchmarks,dev]"

docker compose up -d --build
pytest -m integration
dbt build --project-dir dbt_project --profiles-dir dbt_project
```

Both PostgreSQL integration tests and Airflow DAG tests (`apache-airflow==2.10.4` + PostgreSQL 16) run automatically in [integration-ci.yml](.github/workflows/integration-ci.yml).

## Dashboard & Benchmark Results

| Executive KPIs & 7D Rolling Revenue | Category Revenue & Margin Drill-Down |
| :---: | :---: |
| ![Executive KPIs](docs/screenshots/dashboard_executive_kpis.png) | ![Profitability Products](docs/screenshots/dashboard_profitability_products.png) |

| Multi-Scale Query Latency (10K / 100K / 1M) | Spark & Delta Optimizations (100K) |
| :---: | :---: |
| ![Scaling Latency](docs/screenshots/benchmark_scaling_latency.png) | ![Spark Optimizations](docs/screenshots/benchmark_spark_optimizations.png) |

Summary from [`benchmarks/results/benchmark_results.json`](benchmarks/results/benchmark_results.json) (seed `42`, Windows 11, 8 cores, `7.84 GB` RAM):
- **1M-Row DuckDB Parquet Scan:** `0.0390s` warm scan (`25.64M rows/s`, `14.01 MB` Snappy Parquet, `$187,785,792.23` reconciled net revenue).
- **100K PySpark Partition Pruning:** `1.1057s` full scan reduced to `0.2139s` (`5.17x` speedup via `order_month` pruning).
- **100K Shuffle & AQE Tuning:** `2.3977s` (`200` partitions, AQE off) reduced to `0.7420s` (`4` partitions, AQE on; `3.23x` speedup).
- **Late-Update & Partial Refund Replay:** Customer city/tier mutation + delayed `$75.00` partial refund on a `$250.00` order settled at `$175.00` net with `$0.00` variance across replay runs ([`late_refund_demo.json`](benchmarks/results/late_refund_demo.json)).

## Testing & Validation

```powershell
# Lint & unit tests with coverage
ruff check .
sqlfluff lint sql/analytics
pytest tests/unit --cov=ingestion --cov=spark_jobs --cov=monitoring --cov=governance --cov=scripts --cov=dashboard --cov=benchmarks --cov=snowflake --cov-report=term-missing --cov-fail-under=85

# Validate contracts, dbt models (postgres & snowflake targets), and Terraform stacks
lakehouse-audit --validate-contracts --data-dir data/sample --fail-on-error
dbt parse --project-dir dbt_project --profiles-dir dbt_project
terraform fmt -check -recursive terraform
terraform -chdir=terraform/environments/dev init -backend=false
terraform -chdir=terraform/environments/dev validate

# Re-run benchmarks & regenerate charts/screenshots
python -m benchmarks.run_benchmarks --output-dir benchmarks/results --scales 10000 100000 1000000
python -m benchmarks.generate_charts --input-dir benchmarks/results --output-dir docs/screenshots
python -m scripts.capture_dashboard_screenshots --output-dir docs/screenshots
```

## Cloud Deployment Guides

- [docs/cost_assumptions.md](docs/cost_assumptions.md): Azure/Snowflake deployment order, budget caps, auto-suspend settings, and Terraform teardown.
- [docs/performance_report.md](docs/performance_report.md): Benchmark methodology, Spark execution plan notes, and warehouse loader comparison.
- [docs/recovery_runbook.md](docs/recovery_runbook.md): Checkpoint recovery, atomic PostgreSQL rollback, Delta Time Travel restore, and Silver quarantine triage.
- [powerbi/README.md](powerbi/README.md) & [terraform/README.md](terraform/README.md): Semantic model and infrastructure module references.
