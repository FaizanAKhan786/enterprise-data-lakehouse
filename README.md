# Enterprise Data Lakehouse & ETL Platform

A production-style end-to-end **Enterprise Data Lakehouse & ETL Platform** demonstrating Medallion architecture (**Raw -> Bronze -> Silver -> Gold -> PostgreSQL Warehouse -> dbt Dimensional Marts**) orchestrated with **Apache Airflow**, powered by **PySpark + Delta Lake**, and containerized with **Docker Compose**.

> **Synthetic Data Notice**: All datasets used in this repository are deterministically generated synthetic retail/e-commerce records (`customers`, `products`, `orders`, `order_items`, `payments`, `events`). They do not represent real company or customer data.

---

## Tech Stack

- **Language & Config**: Python 3.12, Pydantic v2, SQLAlchemy 2.0, `structlog`
- **Lakehouse Engine**: Apache Spark 3.5.3 + Delta Lake 3.2.1
- **OLTP & Warehouse**: PostgreSQL 16
- **Analytics Engineering**: `dbt-core` + `dbt-postgres`
- **Orchestration**: Apache Airflow
- **Testing & Quality**: `pytest`, `ruff`, GitHub Actions
- **Containerization**: Docker & Docker Compose

---

## Quick Start (Day 1 Foundation)

1. **Configure environment**:
   ```bash
   cp .env.example .env
   ```

2. **Generate deterministic synthetic retail dataset (demo scale: ~14,200 records)**:
   ```bash
   python -m scripts.generate_dataset --scale demo --seed 42 --output-dir data/sample
   ```

3. **Start PostgreSQL container**:
   ```bash
   docker compose up -d postgres
   ```

4. **Seed PostgreSQL `source_oltp` tables**:
   ```bash
   python -m scripts.generate_dataset --scale demo --seed 42 --output-dir data/sample --seed-postgres
   ```

5. **Run Day 1 unit smoke tests**:
   ```bash
   python -m pytest -m unit
   ```

---

## Project Structure

```text
enterprise-data-lakehouse/
  .github/workflows/     # GitHub Actions CI workflows
  .agents/workflows/     # Daily autonomous execution workflow
  airflow/dags/          # Airflow ETL DAG definitions
  config/                # Pydantic settings & runtime config
  data/sample/           # Tracked 10K+ demo synthetic retail dataset
  docs/                  # Architecture & acceptance documentation
  ingestion/             # Synthetic data generator & source connectors
  spark_jobs/            # Bronze, Silver, Gold PySpark + Delta jobs
  dbt_project/           # dbt-postgres staging & dimensional models
  sql/                   # Postgres init DDL & analytical queries
  tests/unit/            # Fast deterministic unit tests
  tests/integration/     # Postgres, Spark/Delta, and E2E tests
  scripts/               # CLI entrypoints & benchmark runners
  monitoring/            # Pipeline run metrics & quality checks
```

---

## Delivery Progress

See [ROADMAP.md](ROADMAP.md) and [PROJECT_STATUS.md](PROJECT_STATUS.md) for daily milestone tracking (Dec 9–16, 2026).
