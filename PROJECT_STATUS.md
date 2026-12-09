# Project Status — Enterprise Data Lakehouse & ETL Platform

- **Current Phase**: Day 2 — Incremental Ingestion & Source Connectors (Completed and verified in file-based mode; PostgreSQL container verification remains blocked on host BIOS virtualization)
- **Last Updated**: 2026-12-10T00:20+03:00 (Asia/Qatar)
- **Repository**: `FaizanAKhan786/enterprise-data-lakehouse`

## Milestone Progress

| Day | Date | Milestone | Status |
| :--- | :--- | :--- | :--- |
| Day 1 | Dec 9, 2026 | Foundation, Docker/Postgres setup, dataset generator, docs, smoke tests | Partial (Blocked on Host Docker Virtualization) |
| Day 2 | Dec 10, 2026 | Incremental ingestion & source connectors | Completed locally (File-mode verified; PG integration skipped) |
| Day 3 | Dec 11, 2026 | PySpark & Delta Lake medallion pipelines | Pending |
| Day 4 | Dec 12, 2026 | Apache Airflow orchestration | Pending |
| Day 5 | Dec 13, 2026 | PostgreSQL analytics warehouse & dbt dimensional models | Pending |
| Day 6 | Dec 14, 2026 | Automated testing, monitoring & GitHub Actions CI | Pending |
| Day 7 | Dec 15, 2026 | Benchmarks, final documentation & `v1.0.0` release | Pending |

## Completed in Day 2
- Implemented custom ingestion exceptions (`ingestion/exceptions.py`) and explicit Pydantic v2 schema contracts (`ingestion/contracts.py`) with UTC timestamp normalization, `Decimal` currency precision (`ROUND_HALF_UP`), order total consistency checks, and `ENTITY_SPECS` registry.
- Implemented incremental extraction connectors (`ingestion/adapters.py`): `CsvSourceAdapter`, `JsonlSourceAdapter`, `PostgresSourceAdapter`, and optional `RestApiSourceAdapter` (FX rates).
- Implemented atomic JSON and PostgreSQL watermark/checkpoint stores (`ingestion/watermarks.py`: `JsonWatermarkStore`, `PostgresWatermarkStore`, `CompositeWatermarkStore`) with configurable late-arriving lookback windows.
- Implemented idempotent raw landing writer with deduplication and dead-letter quarantine (`ingestion/landing.py`), pipeline orchestrator (`ingestion/pipeline.py`) with per-run JSON audit manifests (`_runs/<run_id>.json`), batched PostgreSQL cursor extraction, and CLI (`ingestion/cli.py`).
- Implemented deterministic incremental delta & late-arriving batch simulator (`scripts/simulate_incremental_batch.py`).
- Verified `ruff check .` (0 errors) and `pytest -m unit` (10/10 passed, including double-run idempotency, late-arriving updates, run manifests, and strict/quarantine schema validation).
- Executed consecutive CLI runs on 10,643 base records + simulated delta (5 updated orders, 10 new orders/payments/events): Run 2 skipped 100% boundary duplicates (`records_new_or_updated: 0`); post-delta Run 3 ingested exact 15 order changes (landing total `2010`), 10 payments (`2068`), and 10 events (`2210`).

## Remaining Blocker (Host Virtualization for PostgreSQL Container)
- **Exact Error**: `starting engine: engine linux/wsl failed to start: checking preconditions: Virtual Machine Platform not enabled` / `No virtualization available` (`VirtualizationFirmwareEnabled = False`).
- **Impact**: `test_postgres_schemas_and_seed_smoke` and `test_postgres_incremental_ingestion_double_run` skip cleanly when PostgreSQL is unreachable (`9 passed, 2 skipped` in full `pytest`).
- **Remaining Work**: Enable Intel VT-x + Virtual Machine Platform (or local PostgreSQL 16), start Postgres (`docker compose up -d postgres`), run `python -m scripts.init_db`, seed `raw_src`, and run `pytest -m integration`.
