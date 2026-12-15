# Data Lineage, ERD & Star Schema Design

## Logical End-to-End Lineage

```mermaid
flowchart LR
    SRC["15 Retail Entities (CSV, JSONL, Parquet, PG, REST API)"] -->|"ADF ForEach / Incremental Python Ingestion"| RAW["ADLS Gen2 raw / data/landing"]
    RAW -->|"Auto Loader / Bronze PySpark (_batch_id, _schema_version)"| BRONZE["Bronze Delta Tables"]
    BRONZE -->|"Silver Dedup, Decimal Casts, PII SHA-256 Masking, MERGE"| SILVER["Silver Delta Tables"]
    BRONZE -->|"Failed Schema/Currency/Math Rules (_rejection_reason)"| QUAR["Silver _quarantine Delta"]
    SILVER -->|"Broadcast Joins + AQE -> 10 Business Aggregates"| GOLD["Gold Delta Tables"]
    SILVER -->|"Bounded toLocalIterator + PG COPY Atomic Swap"| PGDW["PostgreSQL analytics_dw"]
    GOLD -->|"PG COPY / Delta Version-Pinned Parquet Export"| SF["Snowflake RAW -> MARTS"]
    PGDW -->|"dbt-postgres / dbt-snowflake (SCD1, SCD2, 8 Facts, 8 Dims)"| MARTS["analytics_dw_marts"]
    SF --> MARTS
    MARTS -->|"52 SQL Queries / TMSL model.bim / Streamlit + DuckDB"| BI["Power BI & Streamlit UI"]
```

## Dimensional Star Schema ERD (dbt Marts)

```mermaid
erDiagram
    DIM_CUSTOMERS ||--o{ FACT_ORDERS : places
    DIM_CUSTOMERS_SCD2 ||--o{ FACT_ORDERS : "point_in_time_tier"
    DIM_DATE ||--o{ FACT_ORDERS : ordered_on
    DIM_STORES ||--o{ FACT_ORDERS : fulfills
    DIM_PRODUCTS ||--o{ FACT_ORDER_ITEMS : included_in
    FACT_ORDERS ||--o{ FACT_ORDER_ITEMS : contains
    FACT_ORDERS ||--o{ FACT_PAYMENTS : settled_by
    DIM_PAYMENT_METHODS ||--o{ FACT_PAYMENTS : via_rail
    FACT_ORDERS ||--o{ FACT_SHIPPING : shipped_via
    FACT_ORDERS ||--o{ FACT_RETURNS : returned_in
    DIM_PRODUCTS ||--o{ FACT_INVENTORY_SNAPSHOTS : stocked_as
    DIM_STORES ||--o{ FACT_INVENTORY_SNAPSHOTS : stored_at
    DIM_SUPPLIERS ||--o{ DIM_PRODUCTS : supplies
    DIM_STORES ||--o{ DIM_EMPLOYEES : employs
```

*Governance Note: `governance/data_contracts.yaml` and `governance/data_dictionary.csv` document static schema contracts and column-level PII classifications locally, whereas live Unity Catalog runtime lineage queries reside in `governance/unity_catalog/03_audit_and_lineage_queries.sql` for authorized UC workspaces.*
