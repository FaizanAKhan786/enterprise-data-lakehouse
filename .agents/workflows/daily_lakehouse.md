---
description: Execute the next daily milestone of the Enterprise Data Lakehouse & ETL Platform in Asia/Qatar timezone.
---

# Daily Enterprise Data Lakehouse Execution Workflow

1. Check the current local date and time in `Asia/Qatar` (`UTC+03:00`).
2. Read `PROJECT_STATUS.md`, `ROADMAP.md`, `docs/acceptance_checklist.md`, and `git log -n 10 --oneline` to determine completed milestones and the exact target milestone for today's date:
   - **2026-12-10**: Day 1 — Foundation, environment, Docker/PostgreSQL, dataset generator, docs, smoke tests
   - **2026-12-11**: Day 2 — Incremental ingestion adapters, schemas, watermarks, double-run verification
   - **2026-12-12**: Day 3 — PySpark & Delta Lake medallion (Bronze, Silver, Gold) pipelines & tests
   - **2026-12-13**: Day 4 — Apache Airflow DAG orchestration, retries, backfill safety, manual DAG run
   - **2026-12-14**: Day 5 — PostgreSQL warehouse & dbt-postgres dimensional models (`dim_*`, `fact_orders`), tests, SQL queries
   - **2026-12-15**: Day 6 — Automated test expansion, `ruff`, GitHub Actions CI, monitoring/audit metrics
   - **2026-12-16**: Day 7 — End-to-end benchmark, polished `README.md`, security/secret audit, `v1.0.0` tag
3. Inspect existing code and containers (`docker compose ps`, `git status`) before editing; never recreate already working modules.
4. Implement real, functional code for the active milestone (no stubs or fake outputs).
5. Run linters (`ruff check .`), unit tests (`pytest -m unit`), integration tests (`pytest -m integration`), and end-to-end verification commands; inspect logs and fix any failures.
6. Update `PROJECT_STATUS.md` and `docs/acceptance_checklist.md` with verified results only.
7. Verify `git status` contains no `.env`, secrets, credentials, large generated data, or local DB volumes.
8. Commit the verified milestone with the planned message and push to `origin main` (and tag `v1.0.0` on Day 7).
9. Report using the required Daily Report Format.
