# Resume Bullets & Verified Skills Matrix — Enterprise Retail Data Lakehouse

*All bullets below cite strictly measured outputs and repository artifacts verified in this codebase. No employer experience or unverified live cloud deployments are claimed.*

## Five Resume-Ready Achievement Bullets

1. **Architected an end-to-end Azure, Databricks, Snowflake & PostgreSQL retail lakehouse** spanning 15 normalized entities, idempotent lookback-watermark ingestion (`CSV`/`JSONL`/`Parquet`/paginated REST), and Bronze/Silver/Gold Delta Lake pipelines with SHA-256 PII masking, `_rejection_reason` quarantine routing, Delta Time Travel, and Change Data Feed (CDF).
2. **Eliminated unbounded Spark `collect()` driver OOM bottlenecks** by re-engineering `scripts/load_warehouse.py` to stream `toLocalIterator` batches into PostgreSQL `COPY ... FROM STDIN` staging tables with atomic transactional swaps and Delta version-pinned active-row Parquet exports for Snowflake `COPY INTO`.
3. **Engineered a cross-database dbt star schema (`dbt-postgres` + `dbt-snowflake` targets)** featuring adapter-dispatched SQL macros, 15 staging views, 3 intermediate models, 9 conformed dimensions (including SCD Type 2 `snap_customers` with overlap tests and `STORE-UNKNOWN` late-dimension handling), 8 incremental/mart facts, 2 seeds, 40+ dbt tests, and 52 analytical SQL queries verified on deterministic DuckDB fixtures and live PostgreSQL CI.
4. **Authored deployable cloud automation & governance artifacts** including metadata-driven Azure Data Factory pipelines (`ForEach`, `Lookup`, `Get Metadata`), Databricks Asset Bundles & notebooks, Unity Catalog RBAC/masking/row-filter DDL, Snowflake warehouses/Snowpipe/Streams & Tasks/Dynamic Tables, and multi-environment Terraform (`dev`/`test`/`prod`) validated with `terraform fmt` & `terraform validate`.
5. **Built interactive Power BI semantic artifacts (`model.bim`, DAX, Power Query M, RLS) and a live 6-tab Streamlit + DuckDB dashboard** backed by automated GitHub Actions PR & PostgreSQL/Airflow integration CI, deterministic replay/late-refund reconciliation tests, and reproducible 10K–1M benchmarks with headless Playwright screenshots.

---

## Verified Skills & Evidence Matrix

| Technology / Competency | Code & Configuration Path | Test & Validation Path | Verification Status |
| :--- | :--- | :--- | :--- |
| **Python 3.12 & Pydantic Contracts** | `ingestion/contracts.py`, `ingestion/adapters.py`, `ingestion/pipeline.py` | `pytest tests/unit/test_ingestion.py tests/unit/test_recovery_and_replay.py` | **Locally Verified** |
| **PySpark 3.5.3 & Delta Lake 3.2.1** | `spark_jobs/bronze.py`, `spark_jobs/silver.py`, `spark_jobs/gold.py`, `spark_jobs/session.py` | `pytest tests/unit/test_delta_medallion.py` & `benchmarks/run_benchmarks.py` | **Locally Verified** |
| **PostgreSQL Bounded `COPY` & Atomic Swap** | `scripts/load_warehouse.py`, `sql/init/01_init_schemas_and_tables.sql` | `pytest tests/unit/test_warehouse_loader.py` + `tests/integration/` | **Unit Local / Live PG in CI** |
| **dbt Core, SCD2 Snapshots & Cross-DB Macros** | `dbt_project/models/`, `dbt_project/macros/cross_db_macros.sql`, `dbt_project/snapshots/` | `dbt parse` + `pytest tests/unit/test_dbt_models.py` + `integration-ci.yml` | **Parse Local / Build in CI** |
| **Snowflake DDL, Snowpipe, Streams/Tasks, DT** | `snowflake/01..07_*.sql`, `snowflake/deploy_snowflake.py` | `pytest tests/unit/test_snowflake_and_sql.py` (`--dry-run` + `dbt-snowflake` parse in CI) | **Validated / Live Snowflake Blocked (No Creds)** |
| **52 Analytical SQL Queries** | `sql/analytics/01..52_*.sql` | `pytest tests/unit/test_snowflake_and_sql.py` (DuckDB) + `integration-ci.yml` (PG16) | **Locally Verified (DuckDB) / PG in CI** |
| **Azure Data Factory & Unity Catalog** | `azure/adf/`, `databricks/`, `governance/` | `pytest tests/unit/test_azure_and_governance.py` | **Configured & Validated / Cloud Deploy Blocked** |
| **Terraform IaC (`dev`/`test`/`prod`)** | `terraform/modules/*`, `terraform/environments/{dev,test,prod}` | `terraform fmt -check` & `terraform validate` + `tests/unit/test_terraform.py` | **Validated Offline / No Paid Cloud Provisioning** |
| **Power BI & Streamlit + DuckDB UI** | `powerbi/`, `dashboard/app.py`, `dashboard/data_loader.py` | `pytest tests/unit/test_dashboard_and_powerbi.py` + Playwright PNG capture | **Locally Verified** |
| **Apache Airflow 2.10.4** | `airflow/dags/lakehouse_etl_dag.py`, `scripts/orchestrate_e2e.py` | `integration-ci.yml` (`airflow db migrate`, `tasks test`, retry & backfill) | **CI Verified (Linux Runner)** |
| **Benchmarking & Late-Refund Demo** | `benchmarks/run_benchmarks.py`, `benchmarks/generate_charts.py` | `pytest tests/unit/test_benchmarks_and_demo.py` + `benchmarks/results/*` | **Locally Verified (10K–1M; 10M Skipped for 7.8GB RAM)** |
