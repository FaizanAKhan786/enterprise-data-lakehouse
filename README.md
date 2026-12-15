# Enterprise Retail Data Lakehouse (Azure • Databricks • Snowflake • PostgreSQL • dbt)

[![PR Quality & Unit CI](https://github.com/FaizanAKhan786/enterprise-data-lakehouse/actions/workflows/pr-ci.yml/badge.svg)](https://github.com/FaizanAKhan786/enterprise-data-lakehouse/actions/workflows/pr-ci.yml)
[![PostgreSQL, dbt & Airflow CI](https://github.com/FaizanAKhan786/enterprise-data-lakehouse/actions/workflows/integration-ci.yml/badge.svg)](https://github.com/FaizanAKhan786/enterprise-data-lakehouse/actions/workflows/integration-ci.yml)

Production-grade end-to-end retail data engineering platform preserving a fully runnable local **PySpark + Delta Lake + PostgreSQL + Airflow + dbt-postgres** stack while adding deployable **Azure Data Factory**, **Databricks Asset Bundles / Unity Catalog**, **Snowflake DDL / `dbt-snowflake`**, **Power BI Semantic Model (`model.bim`, DAX, M, RLS)**, **Terraform IaC (`dev`/`test`/`prod`)**, **52 verified analytical SQL queries**, and an interactive **6-tab Streamlit analytics dashboard**.

> *All source datasets are deterministically generated synthetic retail records (`data/sample/` & `scripts/generate_dataset.py`). No proprietary company data is used.*

---

## Architecture Overview

```mermaid
flowchart LR
    SRC["15 Retail Entities\n(CSV, JSONL, Parquet, PG, REST API)"] -->|"Python Ingestion & Watermarks\nOR Azure Data Factory ForEach"| LAND["Landing / ADLS Gen2 raw"]
    LAND -->|"PySpark / Databricks Auto Loader"| BRONZE["Bronze Delta Tables\n(_batch_id, _schema_version)"]
    BRONZE -->|"Deduplication, Decimal Casts,\nSHA-256 PII Masking, MERGE"| SILVER["Silver Delta Tables\n(CDF + Time Travel)"]
    BRONZE -->|"Failed Contracts\n(_rejection_reason)"| QUAR["Silver _quarantine"]
    SILVER -->|"Broadcast Joins + AQE"| GOLD["10 Gold Business Delta Tables"]
    SILVER -->|"Bounded toLocalIterator +\nAtomic PG COPY Swap"| PGDW["PostgreSQL analytics_dw"]
    GOLD -->|"Delta Version-Pinned Parquet\nCOPY INTO / Snowpipe"| SF["Snowflake RAW -> MARTS"]
    PGDW -->|"dbt-postgres / dbt-snowflake\n(SCD1, SCD2, 8 Facts, 8 Dims)"| MARTS["Conformed Star Schema"]
    SF --> MARTS
    MARTS -->|"52 SQL Queries / TMSL model.bim"| BI["Power BI & Streamlit UI"]
```

---

## Quick Start (Windows 11 PowerShell 5.1 & Linux)

### Windows 11 (PowerShell 5.1)
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[spark,dbt,dashboard,benchmarks,dev]"

# Generate 15-entity synthetic retail dataset & run local medallion pipeline
python -m scripts.generate_dataset --output-dir data/raw --scale 10000 --include-extended --export-parquet
python -m scripts.orchestrate_e2e --source-mode files

# Launch 6-tab analytics dashboard (http://localhost:8501)
streamlit run dashboard/app.py
```

### Linux / Docker Compose (PostgreSQL + Airflow)
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[spark,dbt,dashboard,benchmarks,dev]"
docker compose up -d --build
pytest -m integration
```

---

## Live Dashboard Screenshots & Measured Benchmarks

| Executive KPIs & 7D Rolling Revenue | Category Revenue & Margin Drill-Down |
| :---: | :---: |
| ![Executive KPIs](docs/screenshots/dashboard_executive_kpis.png) | ![Profitability Products](docs/screenshots/dashboard_profitability_products.png) |

| Multi-Scale Query Latency (10K / 100K / 1M) | Spark & Delta Optimizations (100K) |
| :---: | :---: |
| ![Scaling Latency](docs/screenshots/benchmark_scaling_latency.png) | ![Spark Optimizations](docs/screenshots/benchmark_spark_optimizations.png) |

- **Benchmark Highlights (`10K` -> `100K` -> `1M` orders):** Warm Parquet scan scales cleanly at **25.6M rows/s (`0.039s`)** at `1M` orders (`14.0 MB` Snappy Parquet, reconciled `$187,785,792.23`). PySpark **Partition Pruning** achieved **5.17x speedup (`1.1057s` -> `0.2139s`)**, and **Shuffle + AQE tuning** achieved **3.23x speedup (`2.3977s` -> `0.7420s`)**. See [`docs/performance_report.md`](docs/performance_report.md).
- **Live Delayed Refund & Customer Update Demo:** Mutated customer city/tier and replayed a `$75.00` delayed partial refund against a `$250.00` order — verified `gross = $250.00`, `net_settled = $175.00`, `variance = $0.00`, and zero duplicate counting on replay ([`benchmarks/results/late_refund_demo.json`](benchmarks/results/late_refund_demo.json)).

---

## Test, Validation & Linting Commands

```powershell
# Code quality lint & unit tests with coverage
ruff check .
pytest tests/unit --cov=ingestion --cov=spark_jobs --cov=monitoring --cov=scripts --cov=dashboard --cov=benchmarks --cov=snowflake --cov-report=term-missing

# Validate dbt (Postgres parse + macro/snapshot/40+ test assertions) & Terraform
dbt parse --project-dir dbt_project --profiles-dir dbt_project
terraform fmt -check -recursive terraform
terraform -chdir=terraform/environments/dev init -backend=false
terraform -chdir=terraform/environments/dev validate

# Capture fresh dashboard screenshots & rerun benchmarks
python -m scripts.capture_dashboard_screenshots --output-dir docs/screenshots
python -m benchmarks.run_benchmarks --output-dir benchmarks/results --scales 10000 100000 1000000
```

---

## Verification Matrix & Known Limitations

| Scope | Status | Verification Details |
| :--- | :--- | :--- |
| **Core Python Ingestion, Contracts, Replay/Recovery** | Locally Verified | Verified with pytest (`test_ingestion.py`, `test_recovery_and_replay.py`, `test_generator.py`) including order-level key parity |
| **PySpark 3.5.3 + Delta 3.2.1 (10 Gold tables, PII Masking, CDF, Time Travel)** | Locally Verified | Verified in `test_delta_medallion.py` & `benchmarks/run_benchmarks.py`; Liquid Clustering requires DBR 13.3+ |
| **52 Analytical SQL Queries & Snowflake DDL Dry-Run** | Locally Verified | Executed all 52 queries on deterministic DuckDB fixtures in `test_snowflake_and_sql.py`; PG16 parity in CI |
| **Streamlit Dashboard & Power BI (`model.bim`, DAX, M, RLS)** | Locally Verified | Tested in `test_dashboard_and_powerbi.py` + headless Playwright screenshot capture |
| **Terraform IaC (`dev`/`test`/`prod`)** | Validated Offline | `terraform fmt -check` & `terraform validate` passed across all 3 envs (`azurerm v4.81.0`, `snowflake v0.100.0`) |
| **Live PostgreSQL + dbt Lifecycle + Apache Airflow DAG** | Verified via Linux CI | Host BIOS (`VirtualizationFirmwareEnabled=False`) blocks local Docker Desktop; `.github/workflows/integration-ci.yml` runs live `postgres:16-alpine` + `apache-airflow==2.10.4` |
| **Azure ADF / Databricks / Snowflake Cloud Apply** | Configured & Validated Only | Deployable artifacts ready (`azure/adf/`, `databricks/`, `snowflake/`, `terraform/`); no live paid cloud accounts provisioned |
| **10M-Row Benchmark** | Skipped Intentionally | Local host has `7.84 GB` total RAM (`<2 GB` free), making `10M` local Spark unsafe without OOM |

---

## Key Documentation & Evidence
- [`ACCEPTANCE_CRITERIA.md`](ACCEPTANCE_CRITERIA.md) & [`PROJECT_STATUS.md`](PROJECT_STATUS.md) — Requirement ledger and delivery status
- [`docs/architecture.md`](docs/architecture.md) & [`docs/data_lineage_and_erd.md`](docs/data_lineage_and_erd.md) — Architecture, ERD, and medallion flow diagrams
- [`docs/performance_report.md`](docs/performance_report.md) — Full benchmark measurements, Spark execution plans, and late-refund demo
- [`docs/cost_assumptions.md`](docs/cost_assumptions.md) & [`docs/recovery_runbook.md`](docs/recovery_runbook.md) — Cloud cost controls and incident recovery runbooks
- [`docs/INTERVIEW_PREPARATION.md`](docs/INTERVIEW_PREPARATION.md) — 75 project-specific technical Q&As, demo script, and postmortem notes
- [`docs/RESUME_BULLETS.md`](docs/RESUME_BULLETS.md) — Five achievement bullets and verified skills matrix
