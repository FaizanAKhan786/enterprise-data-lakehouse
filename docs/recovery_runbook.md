# Operational Recovery & Troubleshooting Runbook

## 1. Crash During Incremental Extraction (`ingestion/`)
- **Symptom:** Job aborts mid-entity before updating `ingestion_watermarks.json`.
- **Why Safe:** Checkpoints write to `.tmp` and rename atomically *after* landing JSONL commits complete.
- **Recovery:** Re-run ingestion (`python -m ingestion.pipeline --run-id <retry_id>`). Lookback (`lookback_minutes=60`) and primary-key deduplication prevent duplicate records.

## 2. Failure Mid-Load in PostgreSQL Warehouse Refresh (`scripts/load_warehouse.py`)
- **Symptom:** Connection drop or constraint error while loading `analytics_dw`.
- **Why Safe:** `copy_batches_to_postgres_atomic` writes into a session-scoped `TEMP TABLE ... ON COMMIT DROP` and swaps inside a single transaction, leaving prior tables intact on failure.
- **Recovery:** Inspect exception logs, resolve upstream data or connectivity issues, and re-run `python -m scripts.load_warehouse`.

## 3. Accidental Overwrite or Bad MERGE in Delta Lake (`spark_jobs/`)
- **Symptom:** Unexpected row drops or schema regression in Silver/Gold Delta tables.
- **Recovery:** Inspect history and restore a prior commit via Delta Time Travel (`versionAsOf`):
  ```python
  spark.read.format("delta").option("versionAsOf", N).load("data/silver/orders")
  DeltaTable.forPath(spark, "data/silver/orders").restoreToVersion(N)
  ```

## 4. Quarantined Records in Silver (`data/silver/_quarantine/<entity>`)
- **Symptom:** `rejected_rows > 0` logged during Silver transformation.
- **Triage:** Query rejection reasons:
  ```sql
  SELECT _rejection_reason, count(*)
  FROM delta.`data/silver/_quarantine/orders`
  GROUP BY 1
  ```
  Fix the upstream CSV/API payload and replay with an updated `updated_at`.

## 5. Running PostgreSQL & Airflow Checks Without Local Docker
- **Symptom:** `docker compose up` unavailable when running on a Windows machine without nested virtualization.
- **Workaround:** Run unit, Spark, Delta, DuckDB SQL, and Streamlit tests inside `.venv`, and trigger `.github/workflows/integration-ci.yml` (`postgres:16-alpine` + `apache-airflow==2.10.4`) for full integration validation.
