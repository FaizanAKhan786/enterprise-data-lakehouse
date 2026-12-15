# Operational Recovery & Troubleshooting Runbook

## 1. Crash During Incremental Extraction (`ingestion/`)
- **Symptom:** Job aborts mid-entity before updating `ingestion_watermarks.json`.
- **Why Safe:** Checkpoints write to `.tmp` and rename atomically *after* landing JSONL commit completes.
- **Recovery:** Simply re-run ingestion (`python -m ingestion.pipeline --run-id <retry_id>`). Lookback (`lookback_minutes=60`) + primary-key deduplication produces zero duplicate records.

## 2. Failure Mid-Load in PostgreSQL Warehouse Refresh (`scripts/load_warehouse.py`)
- **Symptom:** Network timeout or constraint violation during batch upload to `analytics_dw`.
- **Why Safe:** `copy_batches_to_postgres_atomic` writes into a session-scoped `TEMP TABLE ... ON COMMIT DROP`; an error triggers rollback while leaving existing `analytics_dw` tables available to BI tools.
- **Recovery:** Inspect exception log, fix source anomaly or connectivity, and re-run `python -m scripts.load_warehouse`.

## 3. Accidental Overwrite or Bad MERGE in Delta Lake (`spark_jobs/`)
- **Symptom:** Unexpected row drops or schema defect in Silver/Gold Delta table.
- **Recovery:** Query prior commit via Time Travel (`versionAsOf`):
  ```python
  spark.read.format("delta").option("versionAsOf", N).load("data/silver/orders")
  DeltaTable.forPath(spark, "data/silver/orders").restoreToVersion(N)
  ```

## 4. Quarantined Records in Silver (`data/silver/_quarantine/<entity>`)
- **Symptom:** Alert on `rejected_rows > 0` during Silver transformation.
- **Triage:** Query `SELECT _rejection_reason, count(*) FROM delta.`data/silver/_quarantine/orders` GROUP BY 1`. Remediate upstream CSV/API payload and replay the corrected batch with a newer `updated_at`.

## 5. Docker Virtualization Unavailable on Windows Host (`Virt: False`)
- **Symptom:** `docker compose up` fails because BIOS VT-x is disabled.
- **Mitigation:** Run all local unit/Spark/Delta/DuckDB/Streamlit checks natively inside `.venv`, and rely on `.github/workflows/integration-ci.yml` (`postgres:16-alpine` + `apache-airflow==2.10.4` Linux runners) for live DB and Airflow verification.
