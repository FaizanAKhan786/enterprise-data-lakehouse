# Enterprise Data Lakehouse & ETL Platform

End-to-end data engineering platform implementing a Medallion Lakehouse (**PySpark + Delta Lake**), **PostgreSQL** operational source and analytics warehouse, **dbt-postgres** dimensional star schema, **Apache Airflow** orchestration, and automated **pytest** / **ruff** quality checks.

> **Synthetic Data Notice:** All included sample and generated datasets (`customers`, `products`, `orders`, `order_items`, `payments`, `events`) are deterministically generated synthetic retail records created for engineering demonstration and benchmarking—not real customer or company data.

## Architecture

```text
Operational Sources (PostgreSQL raw_src + CSV/JSONL + Optional FX REST API)
  └─▶ Incremental Ingestion (Pydantic contracts, watermark checkpoints, PK dedupe)
        └─▶ Raw Landing Zone (records.jsonl + _quarantine + run manifests)
              └─▶ Bronze Delta Tables (partitioned raw + _delta_log)
                    └─▶ Silver Delta Tables (typed, validated, MERGE-deduplicated)
                          └─▶ Gold Delta Tables (daily_orders, revenue_summary, CLV, product_sales)
                                └─▶ PostgreSQL analytics_dw + dbt-postgres Star Schema
                                      (dim_customers, dim_products, dim_date, fact_orders)
Orchestration: Apache Airflow DAG (enterprise_lakehouse_etl)
```

See [docs/architecture.md](docs/architecture.md) for detailed storage layer contracts and idempotency guarantees.

## Project Structure

```text
enterprise-data-lakehouse/
├── airflow/                # Airflow Dockerfile and enterprise_lakehouse_etl DAG
├── config/                 # Pydantic settings and structured JSON logging
├── data/sample/            # Small deterministic synthetic sample dataset
├── dbt_project/            # dbt-postgres staging views, star-schema marts, and tests
├── docs/                   # Architecture specification and acceptance checklist
├── ingestion/              # Source connectors, contracts, watermarks, landing writer
├── monitoring/             # Pipeline audit & data quality metrics
├── scripts/                # DB init, dataset generator, warehouse loader, E2E runner
├── spark_jobs/             # PySpark + Delta Lake Bronze/Silver/Gold pipelines
├── sql/
│   ├── init/               # PostgreSQL schema & OLTP/audit DDL
│   └── analytics/          # Cohort retention, Pareto margin, rolling avg, reconciliation SQL
├── tests/
│   ├── unit/               # Fast unit, Delta Lake, Airflow DAG, and dbt manifest tests
│   └── integration/        # PostgreSQL & dbt-postgres integration tests
├── docker-compose.yml
├── Dockerfile
├── Makefile
├── pyproject.toml
└── requirements.txt
```

## Quickstart

### 1. Environment & Dependencies

```bash
cp .env.example .env
python -m venv .venv
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
# Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Infrastructure (Docker Compose)

```bash
# Start PostgreSQL and verify schemas
docker compose up -d postgres
python -m scripts.init_db

# Start full Airflow stack (Webserver on :8080)
docker compose up -d postgres airflow-init airflow-webserver airflow-scheduler
```

### 3. Generate Data & Run Pipelines

```bash
# Generate 10K deterministic synthetic retail dataset (use --scale 1000000 for benchmark)
python -m scripts.generate_dataset --scale 10000 --seed 42 --output-dir data/raw --seed-postgres

# Incremental ingestion (rerun-safe via watermark + primary-key deduplication)
python -m ingestion.cli --source-mode files --source-dir data/raw --landing-dir data/landing

# Simulate late-arriving order updates and new transactions
python -m scripts.simulate_incremental_batch --source-dir data/raw --updates 5 --new-orders 10
python -m ingestion.cli --source-mode files --source-dir data/raw --landing-dir data/landing

# PySpark + Delta Lake medallion pipeline (Bronze -> Silver -> Gold)
python -m spark_jobs.cli --stage all

# Load PostgreSQL analytics_dw & build dbt dimensional models
python -m scripts.load_warehouse --target postgres
dbt source freshness --project-dir dbt_project --profiles-dir dbt_project
dbt build --project-dir dbt_project --profiles-dir dbt_project
```

To run the full pipeline locally without Docker Airflow:

```bash
python -m scripts.orchestrate_e2e --skip-postgres --logical-date 2026-12-13
```

## Warehouse Star Schema (`dbt_project/`)

- **Staging Views (`analytics_dw_staging`):** `stg_customers`, `stg_products`, `stg_orders`, `stg_order_items`, `stg_payments`
- **Dimensional Marts (`analytics_dw_marts`):**
  - `dim_customers`: customer attributes, order counts, lifetime net spend, and spend tier
  - `dim_products`: SKU catalog, unit margin, margin %, units sold, and net sales
  - `dim_date`: calendar spine (`date_key` `YYYYMMDD`, quarter, ISO weekday, weekend flag)
  - `fact_orders`: order-grain fact table with line-item counts and payment capture/refund rollups
- **Quality & Freshness:** `dbt source freshness` on staging tables, `unique`/`not_null`/`relationships`/`accepted_values` schema tests, and singular reconciliation tests.

## Testing & Linting

```bash
ruff check .
pytest -m unit
pytest
```
