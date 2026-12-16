# Enterprise Data Lakehouse Architecture

## Overview

The platform implements a medallion lakehouse and dimensional warehouse pipeline across 15 retail entities (`customers`, `products`, `orders`, `order_items`, `payments`, `refunds`, `returns`, `inventory`, `stores`, `suppliers`, `employees`, `campaigns`, `customer_activity`, `shipping`, and `exchange_rates`). Deterministic datasets are generated via `scripts/generate_dataset.py` at configurable scales (`10K`, `100K`, `1M+`).

## System Flow

```mermaid
flowchart LR
    subgraph Sources["Operational & File Sources"]
        PGSRC[("PostgreSQL raw_src\n(OLTP Tables)")]
        FILES["CSV / JSONL / Parquet\n(data/raw, data/sample)"]
        API["Paginated REST API"]
    end

    subgraph Ingestion["Ingestion Layer"]
        ADAPT["Source Adapters\n& Pydantic Contracts"]
        WM[("etl_audit.etl_watermarks\n& JSON Checkpoints")]
        RAW["Raw Landing Zone / ADLS Gen2 raw"]
    end

    subgraph Lakehouse["PySpark + Delta Lake Medallion"]
        BRZ["Bronze Delta Tables\n(_delta_log + batch metadata)"]
        SLV["Silver Delta Tables\n(Typed, Validated, PII Masked, MERGE)"]
        QUAR["Silver _quarantine\n(_rejection_reason)"]
        GLD["10 Gold Business Delta Tables"]
    end

    subgraph Warehouse["Analytics Warehouse & BI"]
        PGDW[("PostgreSQL analytics_dw")]
        SF[("Snowflake RAW -> MARTS")]
        DBT["dbt-postgres / dbt-snowflake\n(Staging, Int, SCD1/SCD2, Star Schema)"]
        BI["52 SQL Queries / Power BI / Streamlit"]
    end

    ORCH["Airflow DAG / ADF"] -.-> Ingestion
    ORCH -.-> Lakehouse
    ORCH -.-> Warehouse
    MON["Audit Logs & Reconciliation"] -.-> ORCH

    PGSRC --> ADAPT
    FILES --> ADAPT
    API --> ADAPT
    ADAPT <--> WM
    ADAPT --> RAW
    RAW --> BRZ --> SLV --> GLD
    BRZ --> QUAR
    SLV --> PGDW --> DBT --> BI
    GLD --> SF --> DBT
```

## Storage Layers & Contracts

| Layer | Technology | Purpose | Guarantees |
| :--- | :--- | :--- | :--- |
| **Operational Source (`raw_src`)** | PostgreSQL 16 | Simulates transactional retail database | PK/FK constraints, `NUMERIC(12,2)` currency, indexed `updated_at` |
| **Raw Landing** | Partitioned JSONL + Manifest | Immutable extraction snapshots per batch | Watermark-scoped extracts, atomic checkpoint commits |
| **Bronze** | Delta Lake (`_delta_log`) | Raw system of record | Preserves raw columns with `_ingested_at`, `_source_file`, `_run_id`, `_schema_version` |
| **Silver** | Delta Lake (`_delta_log`) | Cleansed, conformed entities | Explicit `DecimalType(12,2)` / UTC casts, SHA-256 PII masking, `MERGE` deduplication, `_quarantine` routing, CDF |
| **Gold** | Delta Lake (`_delta_log`) | Business-level aggregates | Daily/monthly revenue, CLV, retention cohorts, profitability, regional sales, refund rates, payment reconciliation |
| **Analytics Warehouse (`analytics_dw` / Snowflake)** | PostgreSQL + Snowflake + dbt | Dimensional star schema | 15 staging views, 3 intermediate models, 9 dims (incl. `dim_customers_scd2`), 8 facts, 192 dbt build checks |

## Incremental Extraction & Idempotency

- **Watermarks (`etl_audit.etl_watermarks` & `checkpoints`)**: Upper bounds are captured at run start and advanced only after landing commits succeed.
- **Late Updates & Replay Safety**: A 60-minute lookback window paired with Delta `MERGE INTO` and atomic PostgreSQL `COPY` staging swaps keeps reruns and replays idempotent without duplicating primary keys or double-counting refunds.

## Security & Repo Hygiene

- Secrets stay in `.env` (gitignored); `.env.example` holds local defaults for development only.
- Generated large datasets (`data/raw`, `data/bronze`, `data/silver`, `data/gold`) and `postgres_data` volumes are gitignored; only small deterministic fixtures live under `data/sample/`.
