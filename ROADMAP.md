# Enterprise Data Lakehouse & ETL Platform — 7-Day Delivery Roadmap

- **Repository**: `enterprise-data-lakehouse`
- **Owner**: Faizan Ahmed Khan
- **Start Date**: December 9, 2026 (Day 1 initialization)
- **Target Completion**: December 16, 2026
- **Timezone**: `Asia/Qatar` (UTC+03:00)
- **Daily Development Schedule**: 09:00 `Asia/Qatar`

---

## Architecture Overview

```
Data Sources (OLTP PostgreSQL, CSV/JSON files, Optional REST API)
  -> Python Incremental Ingestion (Watermarks & Metadata Checkpoints)
  -> Raw Landing Zone (JSONL / CSV)
  -> Bronze Layer (PySpark + Delta Lake: raw append/merge with ingestion metadata)
  -> Silver Layer (PySpark + Delta Lake: typed, deduplicated, validated, conformed)
  -> Gold Layer (PySpark + Delta Lake: daily revenue, CLV, product sales, order metrics)
  -> PostgreSQL Analytics Warehouse (warehouse schema)
  -> dbt-postgres (staging & dimensional marts: fact_orders, dim_customers, dim_products, dim_date)
  -> Apache Airflow Orchestration & Monitoring / Quality Checks
```

---

## Seven-Day Milestone Plan

### Day 1 — December 10, 2026: Foundation, Environment & Synthetic Dataset
- Inspect environment, installed tools, Git/GitHub connectivity, and container runtime.
- Initialize Git repository and connect to `FaizanAKhan786/enterprise-data-lakehouse`.
- Establish full directory structure, `pyproject.toml`, `requirements.txt`, `Dockerfile`, `docker-compose.yml`, `.env.example`, and `.gitignore`.
- Implement PostgreSQL initialization scripts (`source_oltp`, `metadata`, `warehouse` schemas & tables).
- Implement deterministic synthetic retail dataset generator (`customers`, `products`, `orders`, `order_items`, `payments`, `events`; 10K+ demo scale & 1M+ benchmark mode).
- Author `docs/architecture.md`, `docs/acceptance_checklist.md`, `ROADMAP.md`, and `PROJECT_STATUS.md`.
- Start PostgreSQL container (or verify runtime), seed initial OLTP data, and run smoke tests.
- **Commit**: `Day 1: Initialize data lakehouse architecture and development environment`

### Day 2 — December 11, 2026: Incremental Ingestion & Source Connectors
- Implement CSV, JSONL, optional REST API, and PostgreSQL ingestion adapters.
- Define explicit source data contracts (Pydantic / schema definitions) and metadata tracking.
- Implement persisted watermark/checkpoint extraction for incremental loads and late-arriving updates.
- Add structured logging, exception handling, and unit/integration ingestion tests.
- Run ingestion twice consecutively to verify zero duplicate records and idempotent checkpointing.
- **Commit**: `Day 2: Implement incremental ingestion and source connectors`

### Day 3 — December 12, 2026: PySpark & Delta Lake Medallion Pipelines
- Configure compatible Apache Spark (`3.5.x`) and Delta Lake (`3.2.x`) runtime in Docker.
- Build Bronze Delta tables from raw landing files with audit columns.
- Implement Silver transformations: normalization, explicit casting, null/currency/timestamp validation, and Delta `MERGE` deduplication.
- Build Gold business aggregates: daily revenue, daily orders, customer lifetime value (CLV), and product performance.
- Add integration tests verifying actual `_delta_log` Delta tables, row counts, and merge idempotency.
- **Commit**: `Day 3: Build PySpark Delta Lake medallion pipelines`

### Day 4 — December 13, 2026: Apache Airflow Orchestration
- Configure Apache Airflow in Docker Compose with `LocalExecutor` and PostgreSQL metadata DB.
- Implement DAGs orchestrating ingestion -> Bronze -> Silver -> Gold -> Warehouse load.
- Add task dependencies, retries, SLA/timeouts, failure callbacks, and readable structured logs.
- Ensure backfill and rerun safety via execution dates and idempotent Spark/SQL tasks.
- Trigger a full DAG run manually and verify downstream tables.
- **Commit**: `Day 4: Orchestrate end-to-end ETL using Apache Airflow`

### Day 5 — December 14, 2026: Analytics Warehouse & dbt Dimensional Modeling
- Build PostgreSQL `warehouse` target tables and Gold-to-Postgres loader.
- Initialize `dbt_project` with `dbt-postgres` profile and sources.
- Implement staging models and dimensional marts: `fact_orders`, `dim_customers`, `dim_products`, `dim_date`.
- Add dbt schema tests (`unique`, `not_null`, `relationships`, `accepted_values`) and source freshness checks.
- Add analytical SQL reporting queries and execute `dbt build`.
- **Commit**: `Day 5: Implement warehouse dimensional models and dbt`

### Day 6 — December 15, 2026: Automated Testing, Monitoring & CI
- Expand unit and integration test coverage (missing records, schema drift/errors, duplicate loads, reruns, recovery).
- Configure `ruff` linting/formatting and GitHub Actions CI workflows (`.github/workflows/ci.yml`).
- Implement pipeline audit logging, run status tracking, freshness checks, and data quality metrics in `monitoring/`.
- Verify clean bootstrap from a fresh environment.
- **Commit**: `Day 6: Add automated testing monitoring and CI pipeline`

### Day 7 — December 16, 2026: Benchmarking, Documentation & Release
- Execute full end-to-end pipeline across demo (10K+) and benchmark (1M+) datasets.
- Measure and document partitioning, filtering, and join optimization benchmarks (actual measured timings only).
- Polish `README.md` with Mermaid architecture diagram, CLI commands, real outputs, troubleshooting, and portfolio walkthrough.
- Perform repository security audit (no secrets, `.env`, credentials, or large raw data committed).
- Run full test suite, commit, push, and tag `v1.0.0`.
- **Commit**: `Day 7: Finalize enterprise lakehouse with documentation and benchmarks`
