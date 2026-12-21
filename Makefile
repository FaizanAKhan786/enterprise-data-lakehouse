.PHONY: up down init-db seed ingest medallion warehouse dbt-parse dbt-build e2e audit contracts dashboard benchmarks screenshots tf-validate sql-lint test coverage lint

PYTHON ?= python
PYTEST ?= pytest
RUFF ?= ruff
SQLFLUFF ?= sqlfluff

up:
	docker compose up -d postgres

down:
	docker compose down

init-db:
	$(PYTHON) -m scripts.init_db

seed:
	$(PYTHON) -m scripts.generate_dataset --scale 10000 --seed 42 --output-dir data/raw --include-extended --export-parquet

ingest:
	$(PYTHON) -m ingestion.cli --source-mode files --source-dir data/raw --landing-dir data/landing

medallion:
	$(PYTHON) -m spark_jobs.cli --stage all

warehouse:
	$(PYTHON) -m scripts.load_warehouse --target postgres

dbt-parse:
	dbt parse --project-dir dbt_project --profiles-dir dbt_project

dbt-build:
	dbt source freshness --project-dir dbt_project --profiles-dir dbt_project
	dbt build --project-dir dbt_project --profiles-dir dbt_project

e2e:
	$(PYTHON) -m scripts.orchestrate_e2e --skip-postgres

audit:
	$(PYTHON) -m monitoring.cli --audit-dir data/checkpoints/audit --freshness-dir data/landing

contracts:
	$(PYTHON) -m monitoring.cli --validate-contracts --data-dir data/sample --fail-on-error

dashboard:
	$(PYTHON) -m streamlit run dashboard/app.py

benchmarks:
	$(PYTHON) -m benchmarks.run_benchmarks --output-dir benchmarks/results --scales 10000 100000 1000000
	$(PYTHON) -m benchmarks.generate_charts --input-dir benchmarks/results --output-dir docs/screenshots

screenshots:
	$(PYTHON) -m scripts.capture_dashboard_screenshots --output-dir docs/screenshots

tf-validate:
	terraform fmt -check -recursive terraform
	terraform -chdir=terraform/environments/dev init -backend=false -input=false
	terraform -chdir=terraform/environments/dev validate

sql-lint:
	$(SQLFLUFF) lint sql/analytics

test:
	$(PYTEST)

coverage:
	$(PYTEST) tests/unit --cov=ingestion --cov=spark_jobs --cov=monitoring --cov=governance --cov=scripts --cov=dashboard --cov=benchmarks --cov=snowflake --cov-report=term-missing --cov-fail-under=85

lint:
	$(RUFF) check .
