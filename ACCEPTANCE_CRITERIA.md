# Acceptance Criteria — Enterprise Retail Data Lakehouse

Persistent verification checkpoint ledger. Status legend:
- `[x]` Verified locally or in CI with recorded command & evidence
- `[~]` Implemented & validated syntactically/structurally; live cloud execution requires authorized Azure/Snowflake/Databricks credentials
- `[ ]` Pending

| ID | Requirement | Implementation Path | Verification Command | Status | Evidence / Notes |
| :--- | :--- | :--- | :--- | :--- | :--- |
| AC-01 | Eliminate unbounded `collect()` in warehouse loader; bounded batches + atomic swap + Delta snapshot export | `scripts/load_warehouse.py` | `pytest tests/unit/test_warehouse_loader.py` | [x] | Verified locally: 3/3 passed (`toLocalIterator` + atomic `COPY` staging rollback); live PG tested in Linux CI |
| AC-02 | Real PostgreSQL + dbt (`debug/deps/parse/compile/source freshness/build/snapshot/docs generate`) + Airflow retry/backfill test | `.github/workflows/integration-ci.yml`, `tests/integration/` | `pytest -m integration` (Linux CI) | [ ] | Local host Docker blocked (`Virt: False`); executed in GitHub Actions Linux CI |
| AC-03 | Full load, identical rerun, late updates, recovery, order-level key & total parity | `tests/unit/test_ingestion.py`, `tests/unit/test_recovery_and_replay.py` | `pytest tests/unit/test_recovery_and_replay.py` | [x] | Verified locally: order-level reconciliation catches offsetting +/-$10 errors |
| AC-04 | Extended 15-entity retail generator + CSV/JSON/Parquet/Postgres/paginated REST API + controllable anomalies | `scripts/generate_dataset.py`, `ingestion/contracts.py`, `ingestion/adapters.py` | `pytest tests/unit/test_generator.py tests/unit/test_ingestion.py` | [x] | Verified locally: 15 entities, Parquet, paginated REST API, and 8 anomaly scenarios pass |
| AC-05 | Deployable Azure Data Factory JSON pipelines, linked services, triggers, parameters, deploy script | `azure/adf/` | `pytest tests/unit/test_azure_and_governance.py` | [x] | Verified locally: 13 ADF JSON artifacts, metadata registry, deploy scripts; cloud execution marked configured-only |
| AC-06 | Databricks asset bundle, notebooks, Lakeflow SDP example, PII masking, quarantine reasons, CDF, Time Travel | `databricks/`, `spark_jobs/` | `pytest tests/unit/test_delta_medallion.py` | [x] | Verified locally: 2/2 Spark Delta tests passed (`email_masked`, `_rejection_reason`, Time Travel `v0`, CDF, 10 Gold tables, 9 Parquet snapshots) |
| AC-07 | Unity Catalog SQL, RBAC, row filters, masking, glossary, contracts, access matrix, data dictionary | `governance/` | `pytest tests/unit/test_azure_and_governance.py` | [x] | Verified locally: 3/3 governance & bundle validation tests passed |
| AC-08 | Snowflake DDL, Snowpipe, Streams & Tasks, Dynamic Tables, Time Travel, zero-copy cloning, deploy script | `snowflake/` | `pytest tests/unit/test_snowflake_and_sql.py` | [x] | Verified locally: all 7 ordered DDL scripts & dry-run validator passed (`AUTO_SUSPEND`, `COPY INTO`, RBAC/Masking, Snowpipe, Streams/Tasks, Dynamic Tables, Time Travel/Cloning) |
| AC-09 | `dbt-postgres` + `dbt-snowflake` targets, adapter macros, SCD1/SCD2 snapshots, incremental marts, 40+ dbt tests | `dbt_project/` | `dbt parse` + `pytest tests/unit/test_dbt_models.py` | [x] | Verified locally: `dbt parse` 0 errors across 35 models, 2 seeds, 1 snapshot, >40 dbt tests, and Postgres/Snowflake dispatch macros; live `dbt build` runs in Linux CI |
| AC-10 | 50+ distinct analytical SQL queries verified on deterministic DuckDB fixtures | `sql/analytics/`, `tests/unit/test_snowflake_and_sql.py` | `pytest tests/unit/test_snowflake_and_sql.py` | [x] | Verified locally: 52 distinct SQL queries executed against DuckDB fixtures with exact assertions passing |
| AC-11 | 6 Power BI report specs, DAX, M queries, semantic model + live Streamlit dashboard + real screenshots | `powerbi/`, `dashboard/app.py`, `scripts/capture_dashboard_screenshots.py` | `pytest tests/unit/test_dashboard_and_powerbi.py` | [ ] | Pending |
| AC-12 | Reusable Terraform modules (`dev`/`test`/`prod`) + budgets + `terraform fmt` & `validate` | `terraform/` | `terraform fmt -check -recursive` & `terraform validate` | [ ] | Pending |
| AC-13 | Repeatable benchmarks (10K, 100K, 1M) + optimization comparisons + late-refund demo + charts | `benchmarks/` | `python -m benchmarks.run_benchmarks` | [ ] | Pending |
| AC-14 | >=85% meaningful Python test coverage + fast PR CI + integration CI | `.github/workflows/`, `tests/` | `pytest --cov --cov-report=term-missing` | [ ] | Pending |
| AC-15 | Recruiter README, `docs/`, `docs/INTERVIEW_PREPARATION.md` (75 Q&A), `docs/RESUME_BULLETS.md`, PR + CI check | `README.md`, `docs/` | Clean checkout & `gh pr checks` | [ ] | Pending |
