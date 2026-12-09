# Acceptance Checklist

## Core Engineering Requirements

- [ ] **1. Batch Ingestion**: CSV, JSONL, PostgreSQL (`source_oltp`), and optional public REST API adapters.
- [ ] **2. Incremental Extraction**: Persisted watermarks in `metadata.ingestion_watermarks` handling updates and late-arriving data.
- [ ] **3. Idempotent Loads**: Rerunning ingestion, Spark medallion jobs, or warehouse loads produces zero duplicate records.
- [ ] **4. Medallion Layers**: Genuine Delta Lake (`_delta_log`) Bronze, Silver, and Gold tables.
- [ ] **5. Data Contracts & Types**: Explicit schemas, null handling, `NUMERIC(14,2)` / `DECIMAL(14,2)` currency precision, UTC timestamp consistency.
- [ ] **6. Optimization & Benchmarks**: Partitioning, filtering, and join optimization verified by measured benchmark runs.
- [ ] **7. Airflow Orchestration**: DAGs with task dependencies, retries, timeouts, failure handling, and readable logs.
- [ ] **8. dbt Dimensional Modeling**: Staging & marts (`fact_orders`, `dim_customers`, `dim_products`, `dim_date`), schema tests, freshness checks.
- [ ] **9. Automated Testing**: Unit and integration tests with clear assertions and expected outcomes.
- [ ] **10. CI/CD**: GitHub Actions linting (`ruff`) and lightweight automated tests.
- [ ] **11. Dockerized Environment**: Full `docker-compose.yml` + `Dockerfile` reproducible setup.
- [ ] **12. Portfolio Documentation**: Polished `README.md` with architecture diagram, setup commands, verified outputs, measurements, and troubleshooting.

---

## Day 1 Acceptance Criteria
- [x] Directory structure matches specification
- [x] `pyproject.toml`, `requirements.txt`, `Dockerfile`, `docker-compose.yml`, `.env.example`, `.gitignore` created
- [x] `docker compose config --quiet` validates cleanly (exit 0)
- [x] `sql/init/01_init_schemas.sql` defines `source_oltp`, `metadata`, and `warehouse` schemas
- [x] Deterministic synthetic retail dataset generator supports `demo` (14,543 records generated) and `benchmark` (1M+ mode)
- [x] Unit smoke tests pass (`python -m pytest -m unit`: 4 passed)
- [ ] Live Postgres container startup & connectivity check (Blocked on host: Docker Desktop reports `hasNoVirtualization: true`)
- [x] Initialized Git repository and pushed Day 1 commit to `FaizanAKhan786/enterprise-data-lakehouse`
