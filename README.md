# Enterprise Data Lakehouse & ETL Platform

Production-style end-to-end data engineering platform implementing a Medallion Lakehouse (**PySpark + Delta Lake**), **PostgreSQL** operational source and analytics warehouse, **dbt-postgres** dimensional modeling, **Apache Airflow** orchestration, **pytest** quality gates, and **GitHub Actions** CI.

> **Synthetic Data Notice:** All included sample and generated datasets (`customers`, `products`, `orders`, `order_items`, `payments`, `events`) are deterministically generated synthetic retail records for engineering demonstration and benchmarking—never real customer or company data.

## Current Status (Day 1)
See [ROADMAP.md](ROADMAP.md) and [PROJECT_STATUS.md](PROJECT_STATUS.md) for the seven-day delivery plan and current milestone status.

## Quickstart (Day 1)

```bash
# 1. Configure local environment
cp .env.example .env

# 2. Start PostgreSQL container
docker compose up -d postgres

# 3. Create virtual environment & install dependencies
python -m venv .venv
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
# Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt

# 4. Verify PostgreSQL schemas & tables
python -m scripts.init_db

# 5. Generate deterministic 10K synthetic dataset & seed raw_src tables
python -m scripts.generate_dataset --scale 10000 --seed 42 --output-dir data/raw --seed-postgres

# 6. Run Day 2 incremental ingestion (run twice to verify zero duplicates)
python -m ingestion.cli --source-mode files --source-dir data/raw --landing-dir data/landing
python -m ingestion.cli --source-mode files --source-dir data/raw --landing-dir data/landing

# Optional: simulate late-arriving updates and new records, then ingest delta
python -m scripts.simulate_incremental_batch --source-dir data/raw --updates 5 --new-orders 10
python -m ingestion.cli --source-mode files --source-dir data/raw --landing-dir data/landing

# 7. Run Day 3 PySpark + Delta Lake medallion pipeline (Bronze -> Silver -> Gold)
python -m spark_jobs.cli --stage all

# 8. Run Day 4 End-to-End Orchestration (Airflow in Docker, or local E2E DAG runner)
# With Docker virtualization enabled:
#   docker compose up -d postgres airflow-init airflow-webserver airflow-scheduler
# Local sequential DAG task runner (staging export or PostgreSQL):
python -m scripts.orchestrate_e2e --skip-postgres --logical-date 2026-12-12

# 9. Run unit & integration tests
pytest
```

## Architecture
See [docs/architecture.md](docs/architecture.md) for the system flow diagram, storage layers, and idempotency design.
