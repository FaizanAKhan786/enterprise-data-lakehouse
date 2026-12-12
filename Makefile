.PHONY: up down init-db seed ingest medallion warehouse dbt-build e2e test lint

PYTHON ?= python
PYTEST ?= pytest
RUFF ?= ruff

up:
	docker compose up -d postgres

down:
	docker compose down

init-db:
	$(PYTHON) -m scripts.init_db

seed:
	$(PYTHON) -m scripts.generate_dataset --scale 10000 --seed 42 --output-dir data/raw --seed-postgres

ingest:
	$(PYTHON) -m ingestion.cli --source-mode files --source-dir data/raw --landing-dir data/landing

medallion:
	$(PYTHON) -m spark_jobs.cli --stage all

warehouse:
	$(PYTHON) -m scripts.load_warehouse --target postgres

dbt-build:
	dbt source freshness --project-dir dbt_project --profiles-dir dbt_project
	dbt build --project-dir dbt_project --profiles-dir dbt_project

e2e:
	$(PYTHON) -m scripts.orchestrate_e2e --skip-postgres

test:
	$(PYTEST)

lint:
	$(RUFF) check .
