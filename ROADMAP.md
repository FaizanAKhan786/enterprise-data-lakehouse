# Enterprise Data Lakehouse & ETL Platform — Seven-Day Delivery Roadmap

- **Repository**: `enterprise-data-lakehouse`
- **Start Date**: December 10, 2026
- **Target Completion**: December 16, 2026
- **Timezone**: `Asia/Qatar` (UTC+03:00)
- **Daily Schedule**: 09:00 local time

## Architecture Target

```text
Data Sources (PostgreSQL OLTP + CSV/JSON files + Optional REST API)
  -> Python Incremental Ingestion (watermark/checkpoint tracking)
  -> Raw Landing Zone (partitioned files + metadata)
  -> Bronze Delta Tables (append/merge raw with ingestion audit columns)
  -> Silver Delta Tables (cleaned, typed, schema-enforced, deduplicated)
  -> Gold Delta Tables (business aggregates: revenue, daily orders, CLV, product sales)
  -> PostgreSQL Analytics Warehouse (analytics_dw schema)
  -> dbt-postgres Models (staging -> dim_customers, dim_products, dim_date, fact_orders + tests)
  -> Analytics Queries / Optional Streamlit Dashboard
Orchestration: Apache Airflow DAGs | Quality & Ops: pytest, ruff, GitHub Actions, structured logging
```

---

## Milestone Schedule

### Day 1 — December 10, 2026: Foundation, Environment & Data Simulator
- Inspect environment, installed tools, Docker/Python/Git/GitHub connectivity.
- Initialize Git repository and connect to GitHub (`FaizanAKhan786/enterprise-data-lakehouse`).
- Establish project directory structure, `pyproject.toml`, `requirements.txt`, `Dockerfile`, `docker-compose.yml`, `.env.example`, `.gitignore`.
- Implement PostgreSQL schema initialization (`raw_src`, `analytics_dw`, `etl_audit`) and deterministic synthetic retail/e-commerce dataset generator (`customers`, `products`, `orders`, `order_items`, `payments`, `events`; 10K quick demo default, 1M+ benchmark option).
- Author `docs/architecture.md`, `docs/acceptance_checklist.md`, `ROADMAP.md`, and `PROJECT_STATUS.md`.
- Start PostgreSQL container, verify database connectivity & schema initialization, generate deterministic sample data, and run Day 1 smoke tests.
- Commit: `"Day 1: Initialize data lakehouse architecture and development environment"` and push to GitHub.

### Day 2 — December 11, 2026: Incremental Ingestion & Source Connectors
- Implement CSV/JSON, REST API (optional/mockable), and PostgreSQL ingestion adapters.
- Define explicit source schemas (`pydantic` / contract definitions) and metadata tracking.
- Implement incremental extraction with persisted watermarks/checkpoints handling updates and late-arriving data.
- Add structured logging, exception handling, and ingestion unit/integration tests.
- Run ingestion twice consecutively and verify zero duplicate records / idempotency.
- Commit: `"Day 2: Implement incremental ingestion and source connectors"` and push verified changes.

### Day 3 — December 12, 2026: PySpark & Delta Lake Medallion Pipelines
- Configure compatible PySpark + Delta Lake versions inside Docker and local/CI test environments.
- Build genuine Bronze Delta tables (`_delta_log` verified).
- Implement Silver transformations: normalization, explicit casting, currency precision, timestamp consistency, null handling, validation, and deduplication.
- Build Gold tables: revenue summary, daily orders, customer lifetime value (CLV), product sales aggregates.
- Add tests inspecting actual Delta tables, schemas, upserts (`MERGE`), and idempotency.
- Commit: `"Day 3: Build PySpark Delta Lake medallion pipelines"` and push verified changes.

### Day 4 — December 13, 2026: End-to-End Orchestration with Apache Airflow
- Configure Apache Airflow in Docker Compose with compatible release.
- Implement DAG tasks for ingestion, Bronze, Silver, Gold, and warehouse loading.
- Configure schedules, retries, timeouts, task dependencies, and structured logs.
- Ensure backfill and rerun safety (execution-date / watermark idempotency).
- Trigger complete DAG manually and verify downstream outputs end-to-end.
- Commit: `"Day 4: Orchestrate end-to-end ETL using Apache Airflow"` and push verified changes.

### Day 5 — December 14, 2026: PostgreSQL Warehouse & dbt Dimensional Modeling
- Load Gold/Silver curated outputs into PostgreSQL `analytics_dw` tables.
- Initialize and implement `dbt_project/` using `dbt-postgres`.
- Build `dim_customers`, `dim_products`, `dim_date`, and `fact_orders` plus staging models.
- Implement dbt `unique`, `not_null`, `relationships`, `accepted_values`, and source freshness checks.
- Add complex analytical SQL queries under `sql/` and run `dbt build`.
- Commit: `"Day 5: Implement warehouse dimensional models and dbt"` and push verified changes.

### Day 6 — December 15, 2026: Automated Testing, Monitoring & CI
- Expand unit and integration test suites covering missing records, schema errors, duplicate loads, reruns, and recovery.
- Configure `ruff` linting/formatting and GitHub Actions CI workflows (`.github/workflows/`).
- Add pipeline audit logs, run status tracking, freshness checks, and data quality metrics in `monitoring/`.
- Verify clean setup from a fresh environment.
- Commit: `"Day 6: Add automated testing monitoring and CI pipeline"` and push verified changes.

### Day 7 — December 16, 2026: Benchmarks, Final Documentation & Release v1.0.0
- Execute full end-to-end pipeline and run repeatable benchmarks (dataset size, elapsed time, partitioning/join optimization comparisons, host specs).
- Document measured performance results only.
- Polish `README.md` with Mermaid architecture diagram, CLI commands, outputs, troubleshooting, project walkthrough, and resume bullets with verified metrics.
- Run complete test suite and audit repository for credentials/sensitive files.
- Commit: `"Day 7: Finalize enterprise lakehouse with documentation and benchmarks"`, push, and tag `v1.0.0`.
