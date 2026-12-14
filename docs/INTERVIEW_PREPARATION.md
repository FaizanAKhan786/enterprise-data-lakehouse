# Interview Preparation Guide — Enterprise Retail Data Lakehouse

75 project-specific technical, architectural, operational, and troubleshooting questions tailored for **Azure Data Engineer**, **Databricks Engineer**, **Snowflake Developer**, and **Analytics Engineer** interviews, followed by a live demo script and postmortem of real failures encountered during implementation.

---

## Section A: Local Architecture, Ingestion & Idempotency (Q1–Q15)

**Q1. Walk through the end-to-end data flow in this repository.**
- **Short:** Synthetic/source retail data is extracted incrementally via persisted watermarks to JSONL/Parquet landing zones, transformed through Spark Delta Bronze/Silver/Gold layers, published atomically to PostgreSQL via bounded `COPY` (or ADLS Parquet snapshots to Snowflake), modeled in dbt marts, and surfaced in Power BI / Streamlit.
- **Detailed:** The platform covers 15 retail entities (`customers`, `products`, `orders`, `order_items`, `payments`, `events`, `refunds`, `returns`, `inventory`, `stores`, `suppliers`, `employees`, `campaigns`, `shipping`, `fx_rates`). `ingestion/pipeline.py` tracks checkpoints with a configurable lookback window (`lookback_minutes=60`) so late updates and boundary ties are re-extracted safely without missing records. PySpark (`spark_jobs/`) enforces explicit `DecimalType(12,2)` / UTC `TimestampType` schemas, hashes/masks PII, routes bad rows to `_quarantine` with `_rejection_reason`, merges into Silver Delta tables via watermark-guarded `MERGE`, builds 10 Gold analytics tables, and exports via `scripts/load_warehouse.py`.

**Q2. How do you guarantee idempotent incremental extraction across ties and late-arriving records?**
- **Short:** By storing high-watermarks per entity, rewinding reads by `lookback_minutes`, and deduplicating on primary key + latest `updated_at` in both landing and Silver `MERGE`.
- **Detailed:** An exact `>` filter on `updated_at` drops records that share the same timestamp millisecond across batch boundaries. Instead, `IncrementalIngestionPipeline` computes `effective_since = watermark - timedelta(minutes=lookback_minutes)` (`>=`) and advances the checkpoint only after the entity's landing file has been written atomically (`.tmp` -> `.replace()`). Duplicates introduced by the overlap window are eliminated deterministically via `(primary_key, updated_at DESC)` window ranking.

**Q3. How did you prove replay safety at the order level rather than only aggregate totals?**
- **Short:** `monitoring/quality.py::reconcile_orders_by_key` compares `order_id` -> `total_amount` maps so offsetting errors (e.g., `+$10` on order A and `-$10` on order B) cannot hide behind an equal sum.
- **Detailed:** Aggregate parity checks pass when `+$10` and `-$10` cancel out. `tests/unit/test_recovery_and_replay.py` verifies `reconcile_orders_by_key` explicitly detects missing keys, extra keys, and `$0.01+` amount drift per `order_id`, in addition to running an initial full load, identical replay, late update, and crash recovery.

**Q4. Why did you eliminate `DataFrame.collect()` in `scripts/load_warehouse.py`?**
- **Short:** `collect()` materializes an entire distributed table into Spark driver JVM + Python heap memory, risking OOM crashes on the 7.84 GB host and larger tables; replacing it with `toLocalIterator(prefetchPartitions=True)` streams one partition at a time in bounded batches.
- **Detailed:** `iter_dataframe_batches` yields lists of `batch_size=2000` tuples directly into PostgreSQL `COPY ... FROM STDIN WITH (FORMAT csv, NULL '\N')` targeting an isolated `TEMP TABLE ... ON COMMIT DROP` (`copy_batches_to_postgres_atomic`), then atomically truncates/inserts Gold or `ON CONFLICT DO UPDATE` merges Silver within a single transaction.

**Q5. How does your warehouse refresh protect Power BI / BI readers if a job fails mid-load?**
- **Short:** All `COPY` batches land in a session-scoped staging temp table first; any error triggers transaction rollback so production `analytics_dw` tables remain intact.
- **Detailed:** Verified by `test_atomic_copy_publication_and_rollback_leaves_target_intact` (`simulate_failure_after_staging=True`), a simulated mid-flight failure after staging rolls back cleanly without truncating or polluting `analytics_dw.stg_orders` or `gold_daily_orders`.

**Q6. What schema contracts and anomaly scenarios does the generator/ingestion suite test?**
- **Short:** Pydantic v2 `ContractBase` enforces trimmed strings, ISO UTC datetimes, non-negative `ROUND_HALF_UP` Decimals, valid ISO currency codes (`VALID_CURRENCY_CODES`), order total math (`subtotal - discount + tax`), and supports 8 injected anomaly scenarios.
- **Detailed:** `scripts/generate_dataset.py::inject_anomalies` deterministically generates missing email, missing `customer_id`, corrupt order total math, unsupported currency (`ZZZ`), duplicate `order_id`, schema drift extra column (`extra="ignore"`), late-arriving payments, and partial refunds/soft deletes (`is_deleted=True`).

**Q7. Why use `Decimal` in Python and `DecimalType(12, 2)` / `NUMERIC(12, 2)` in Spark and SQL instead of `FLOAT`/`DOUBLE`?**
- **Short:** IEEE-754 binary floating-point cannot represent decimal fractions like `0.10` or `19.99` exactly, causing penny rounding drift in financial reconciliation.
- **Detailed:** Using fixed-point `Decimal` (`TWO_PLACES = Decimal("0.01")`) in Python contracts, `DecimalType(12, 2)` / `DecimalType(14, 2)` in PySpark Silver/Gold, and `NUMERIC` / `NUMBER` in PostgreSQL/Snowflake guarantees exact order subtotal, tax, capture, and refund reconciliation to the cent.

**Q8. How does `RestApiSourceAdapter` handle paginated REST APIs?**
- **Short:** It iterates pages via page numbers or `next_cursor` tokens with configured retry/backoff rather than assuming a single-payload dump.
- **Detailed:** `ingestion/adapters.py::RestApiSourceAdapter` wraps HTTP or mock fetcher pagination loops cleanly, respects per-page watermarks, and logs structured ingestion telemetry (`records_read`, `records_valid`, `records_invalid`, `duplicates_skipped`).

**Q9. How are timestamps standardized across timezones (`Asia/Qatar`, US, EU)?**
- **Short:** All ingestion contracts normalize naive or offset ISO strings via `dt.astimezone(UTC)` and Spark stores UTC `TimestampType`, isolating display timezone concerns to BI reporting.

**Q10. How did you make atomic checkpoint persistence crash-safe?**
- **Short:** Checkpoints write to a `.tmp` file first and atomically swap into `ingestion_watermarks.json` via `Path.replace()`, preventing half-written JSON corruption on crash recovery.

**Q11. Why did `test_recovery_and_replay` inspect order-level reconciliation after simulating an interrupted load?**
- **Short:** To verify that halting before watermark advancement lets the rerun reprocess cleanly without duplicating rows or leaving orphaned partial updates.

**Q12. How do you separate local Airflow orchestration from cloud ADF scheduling?**
- **Short:** Local Airflow runs `airflow/dags/lakehouse_etl_dag.py` with `source_mode="files"`, while cloud ADF `tr_daily_cloud_lakehouse.json` runs an independent schedule disabled by default in `dev`, enforcing one owner per environment to prevent double-processing the same batch.

**Q13. How does `airflow/dags/lakehouse_etl_dag.py` guarantee safe backfills?**
- **Short:** `build_deterministic_run_id` derives run IDs from `dag_run_id` / `logical_date`, ingestion uses watermark lookbacks, Silver uses `MERGE`, and PostgreSQL `COPY` uses `ON CONFLICT` / transactional Gold swaps.

**Q14. What failure did you hit with PySpark on Windows 11 + Python 3.12?**
- **Short:** `spark.createDataFrame(python_list)` crashes on Python 3.12 Windows with `Python worker exited unexpectedly`, so all ingestion and tests write structured JSONL/CSV/Parquet files and read them natively via JVM Catalyst readers.

**Q15. Why were 4 PostgreSQL integration tests skipped on the Windows 11 development laptop?**
- **Short:** BIOS virtualization (`VirtualizationFirmwareEnabled = False`) prevents Docker Desktop Linux containers from starting; instead of faking DB passes, tests explicitly `pytest.skip` locally and run live against `postgres:16-alpine` in GitHub Actions `.github/workflows/integration-ci.yml`.

---

## Section B: Azure Data Factory & ADLS Gen2 (Q16–Q28)

**Q16. Explain the ADF metadata-driven pipeline design under `azure/adf/`.**
- **Short:** `pl_master_orchestration.json` reads `source_config.json` via a Lookup activity, loops over active sources via `ForEach`, checks file presence with `Get Metadata` + `IfCondition`, executes `pl_ingest_source_to_raw.json`, and invokes `pl_databricks_medallion.json`.
- **Detailed:** Instead of maintaining 15 duplicate Copy pipelines, adding a new entity only requires appending an entry to `azure/adf/metadata/source_config.json` (source format, watermark column, partition key, sink container).

**Q17. How do ADF Linked Services authenticate without hardcoded credentials?**
- **Short:** `ls_adls_gen2.json` and `ls_databricks.json` use ADF's SystemAssigned Managed Identity and `AzureKeyVaultSecret` references backed by `ls_key_vault.json`.

**Q18. How does ADF avoid missing ties during incremental SQL extraction?**
- **Short:** `pl_ingest_source_to_raw.json` captures `@pipeline().parameters.windowUpperBoundUtc` at run start and queries `watermark_col >= last_watermark AND watermark_col <= upper_bound`, advancing the persisted checkpoint only after Copy verification succeeds.

**Q19. How are ADLS Gen2 storage zones organized?**
- **Short:** Seven Hierarchical Namespace containers: `raw`, `bronze`, `silver`, `gold`, `quarantine`, `archive`, and `snowflake-export`, enforced via Terraform `azurerm_storage_data_lake_gen2_filesystem`.

**Q20. What ADLS Gen2 lifecycle & cost controls did you configure?**
- **Short:** `azurerm_storage_management_policy` moves `raw/`, `archive/`, and `quarantine/` blobs to Cool after 30 days, Archive after 90 days, and purges according to environment retention (`90d` dev, `365d` prod).

**Q21. How are ADF environment differences managed across `dev`, `test`, and `prod`?**
- **Short:** Separate parameter JSON files (`azure/adf/parameters/{dev,test,prod}.json`) drive storage URLs, Key Vault names, cluster specs, and trigger enablement, deployed via `deploy_adf.ps1` / `deploy_adf.sh`.

**Q22. How does ADF capture operational audit counts (`read`, `inserted`, `rejected`)?**
- **Short:** Activity outputs (`rowsRead`, `rowsCopied`, `executionDuration`) and Databricks job run IDs flow into audit logs and Azure Log Analytics diagnostic settings (`PipelineRuns`, `ActivityRuns`).

**Q23. Why use a Managed Virtual Network on `azurerm_data_factory`?**
- **Short:** It isolates Integration Runtime compute inside an Azure-managed VNet and pairs cleanly with Private Endpoints when locking down `public_network_enabled = false` in `prod`.

**Q24. How is schema drift handled in ADF Copy vs Silver?**
- **Short:** Bronze/Raw preserves incoming columns (`schema.autoMerge` / `mergeSchema = true` in Spark & `extra="ignore"` in contracts), while Silver explicitly projects governed schema columns so downstream facts do not break unexpectedly.

**Q25. Why separate `ds_adls_raw_parquet.json` vs `ds_postgres_table.json` datasets in ADF?**
- **Short:** Parameterized generic datasets minimize ARM resource sprawl while cleanly isolating binary/Parquet ADLS sinks from relational JDBC sources.

**Q26. When would you choose Event-based Triggers over Schedule Triggers in ADF?**
- **Short:** Schedule triggers (`tr_daily_cloud_lakehouse.json`) fit predictable batch windows and lower Databricks job-cluster startup overhead; Storage Event triggers fit SLA-critical supplier drops.

**Q27. Why disable `shared_access_key_enabled` on ADLS Gen2 in Terraform?**
- **Short:** Disabling account-level SAS keys forces Entra ID / Managed Identity RBAC authentication, eliminating static shared-key leak risk.

**Q28. How do you track whether Azure cloud artifacts are live vs configured-only?**
- **Short:** `ACCEPTANCE_CRITERIA.md` explicitly distinguishes `[x]` locally/CI verified (`test_azure_and_governance.py`, `terraform validate`) from configured-only without an active paid Azure subscription.

---

## Section C: Databricks, PySpark, Delta Lake & Governance (Q29–Q45)

**Q29. Why structure Databricks code as Python modules (`spark_jobs/`) + thin notebooks (`databricks/notebooks/`) + DAB (`databricks.yml`)?**
- **Short:** Thin notebooks only parse widgets and call unit-tested functions in `spark_jobs/`, allowing 100% local pytest verification before deploying via Databricks Asset Bundles (`databricks bundle deploy`).

**Q30. What metadata does Bronze retain (`spark_jobs/bronze.py`)?**
- **Short:** Raw payload fidelity plus `_ingested_at`, `_run_id`, `_source_file`, `_source_type`, `_schema_version`, `_batch_id`, and `_bronze_ingested_at`.

**Q31. How did you implement PII protection in Silver?**
- **Short:** `spark_jobs/silver.py` computes `email_sha256` (deterministic join/dedup hash) and `email_masked` (`a***@domain`), while Unity Catalog (`governance/unity_catalog/02_rbac_row_filters_column_masking.sql`) and Snowflake apply role-gated dynamic masking functions on `email`.

**Q32. Explain Quarantine handling in `spark_jobs/silver.py`.**
- **Short:** Instead of dropping invalid records silently or failing the entire batch on 1 corrupt row, failing records are tagged with explicit `_rejection_reason` (`invalid_currency`, `order_total_mismatch`, `missing_customer_id`, etc.) and appended to `silver/_quarantine/<entity>` Delta tables.

**Q33. Why did `test_delta_medallion.py` initially fail with `DELTA_MISSING_CHANGE_DATA` and how did you fix it?**
- **Short:** Enabling CDF via `ALTER TABLE` after writing version `0` caused version `0` to lack CDF logs when reading `startingVersion=0`; setting `spark.databricks.delta.properties.defaults.enableChangeDataFeed=true` prior to creating `CDF_ENABLED_ENTITIES` recorded CDF from version `0` without an extra transaction commit.

**Q34. Why did Spark emit `Hint (strategy=broadcast) is not supported: build left for left outer join`?**
- **Short:** In Spark SQL, a `LEFT OUTER JOIN` must stream the left table and can only broadcast the right (build) side; wrapping the right table (`F.broadcast(dim)`) enables `BroadcastHashJoin`, which we verified via saved `.explain()` physical plans.

**Q35. Compare Z-Ordering vs Liquid Clustering in Delta Lake (`delta-spark 3.2.1`).**
- **Short:** We benchmarked `DeltaTable.optimize().executeZOrderBy("customer_id")` locally on Delta `3.2.1` to co-locate customer rows for data skipping; Liquid Clustering (`CLUSTER BY`) removes rigid partition directories and incremental rewrite overhead on Databricks Runtime `13.3+` / Delta `3.3+`, and was documented cleanly as requiring runtime upgrade.

**Q36. How do you handle soft deletes and late updates in Silver & Gold without full reloads?**
- **Short:** Silver `customers` and `orders` include `is_deleted` updated atomically by `MERGE ... WHEN MATCHED AND s.updated_at >= t.updated_at`; Gold filters `_active_only` (`not is_deleted`) and Snowflake Parquet snapshots export active rows from a pinned `versionAsOf` snapshot.

**Q37. How does Delta Time Travel support incident recovery?**
- **Short:** `spark.read.format("delta").option("versionAsOf", N)` or `RESTORE TABLE ... TO VERSION AS OF N` lets engineers inspect or roll back bad writes deterministically; tested directly in `test_delta_medallion.py`.

**Q38. What is the difference between Unity Catalog Managed vs External Tables in `governance/unity_catalog/01_catalogs_schemas_locations.sql`?**
- **Short:** External tables bind UC governance onto explicit ADLS `abfss://` paths (`silver/`, `gold/`) so storage survives table drops; Managed tables store files inside UC-managed storage with automatic `VACUUM`/lifecycle management.

**Q39. How are Row Filters and Column Masks enforced in Unity Catalog?**
- **Short:** SQL UDFs (`fn_mask_email`, `fn_region_row_filter`) bound via `ALTER TABLE ... SET MASK` / `ROW FILTER` check `is_account_group_member(...)` so PII auditors see unmasked emails while analysts only see masked hashes and authorized country slices.

**Q40. What is `databricks/lakeflow_sdp_pipeline.py`?**
- **Short:** A declarative Delta Live Tables / Lakeflow Spark Declarative Pipelines blueprint showing `@dlt.table` + `@dlt.expect_or_drop(...)` data quality expectations alongside our imperative batch pipeline.

**Q41. How does `spark.databricks.delta.snapshotPartitions` impact small local Spark workloads?**
- **Short:** Delta defaults `snapshotPartitions` to `50`, causing excessive small-task scheduling overhead locally; aligning it with `shuffle_partitions` in `spark_jobs/session.py` improves local test execution speed.

**Q42. How do you mitigate data skew during Silver->Gold joins?**
- **Short:** Enabling Adaptive Query Execution (`spark.sql.adaptive.enabled=true`), AQE skew join handling, and broadcasting smaller dimension tables (`customers`, `products`, `stores`) avoids massive sort-merge shuffles.

**Q43. Explain the difference between `governance/data_contracts.yaml` and Unity Catalog `system.access.table_lineage`.**
- **Short:** `data_contracts.yaml` and `data_dictionary.csv` are declarative repo documentation + schema SLAs enforced by Pydantic/Spark checks locally, whereas UC `system.access.*` audit and lineage queries are live platform telemetry available only on a UC-enabled Databricks workspace.

**Q44. Why export version-pinned Parquet snapshots (`_read_consistent_delta_snapshot`) for Snowflake instead of reading arbitrary `/silver` folders?**
- **Short:** If a concurrent Spark `MERGE` modifies Delta files while Snowflake `COPY INTO` lists files directly in `/silver/`, Parquet readers without a Delta client would read stale/uncommitted parquet parts; pinning `versionAsOf` and exporting active rows creates a transactionally consistent snapshot.

**Q45. How do the 10 Gold Delta tables support downstream BI?**
- **Short:** They pre-aggregate operational grains (`daily_orders`, `revenue_summary`, `customer_lifetime_value`, `product_sales`, `monthly_revenue`, `retention_cohorts`, `profitability_summary`, `regional_sales`, `refund_rates`, `payment_reconciliation`) directly aligned with the 6 Power BI report pages.

---

## Section D: Snowflake, dbt Cross-DB Modeling & Analytical SQL (Q46–Q62)

**Q46. Compare `COPY INTO`, Snowpipe, Streams & Tasks, and Dynamic Tables in `snowflake/`.**
- **Short:** Batch `COPY INTO` (primary path) gives deterministic cost control on scheduled ADLS snapshots with 64-day file deduplication; Snowpipe automates continuous micro-batch arrival via Azure Event Grid; Streams + Tasks run incremental CDC merges; Dynamic Tables declaratively maintain Gold aggregates with a `TARGET_LAG = '1 hour'` SLA.

**Q47. Why separate Snowflake Virtual Warehouses into `INGESTION_WH`, `TRANSFORM_WH`, and `BI_REPORTING_WH`?**
- **Short:** Workload isolation keeps heavy dbt transforms or `COPY INTO` backfills from queuing Power BI executive queries, and lets each warehouse use distinct `AUTO_SUSPEND` (`60s` vs `120s`) and scaling policies (`ECONOMY` vs `STANDARD`) under `LAKEHOUSE_MONTHLY_CAP`.

**Q48. How do you make Snowflake DDL safe and cost-controlled from Day 1?**
- **Short:** `snowflake/01_warehouses_databases_schemas.sql` creates `RESOURCE MONITOR LAKEHOUSE_MONTHLY_CAP` (75% notify, 90% suspend, 100% immediate suspend) and `INITIALLY_SUSPENDED = TRUE` on every warehouse.

**Q49. How did your dbt project handle Postgres vs Snowflake SQL dialect differences?**
- **Short:** `dbt_project/macros/cross_db_macros.sql` dispatches `sum_if` (`FILTER (WHERE ...)` on Postgres vs `CASE WHEN ...` on Snowflake), `cast_timestamp` (`timestamptz` vs `timestamp_tz`), `cast_numeric`, `date_to_key`, `iso_day_of_week`, and `generate_date_spine` (`generate_series` vs `table(generator(...))`).

**Q50. Why isolate `dbt-snowflake` verification in its own virtual environment?**
- **Short:** Keeping `dbt-postgres` in `.venv` prevents dependency version conflicts while CI verifies `dbt parse --target snowflake` in an isolated `/tmp/venv-snowflake`.

**Q51. How do you implement Slowly Changing Dimensions (Type 1 vs Type 2) in dbt?**
- **Short:** `dim_customers` provides Type 1 current state joined to `int_customer_order_history`, while `snapshots/snap_customers.sql` (`strategy='timestamp'`, `updated_at='updated_at'`, `invalidate_hard_deletes=True`) feeds `dim_customers_scd2` with `valid_from`, `valid_to`, and `is_current` intervals.

**Q52. How do you verify SCD Type 2 interval integrity?**
- **Short:** Via custom generic test `no_overlapping_scd_intervals` using `LEAD(valid_from) OVER (PARTITION BY customer_id ORDER BY valid_from)` plus singular test `assert_scd2_single_current_row_per_customer.sql`.

**Q53. How did you handle late-arriving dimensions in `fact_orders`?**
- **Short:** `dim_stores` unions a deterministic fallback row (`STORE-UNKNOWN`) when missing, and `fact_orders` applies `coalesce(o.store_id, 'STORE-UNKNOWN')` so foreign key `relationships` tests pass without dropping late orders while `47_late_dimension_unassigned_store_audit.sql` tracks unmapped rows for backfill.

**Q54. How are incremental models (`fact_orders`, `fact_order_items`, `fact_payments`, `fact_customer_activity`) kept consistent with `full-refresh`?**
- **Short:** Filtering on `updated_at >= max(updated_at)` combined with `unique_key` (`order_id`) and `on_schema_change='sync_all_columns'` updates changed orders (such as delayed refunds or status transitions) idempotently without duplicating rows.

**Q55. Why did DuckDB execute `round(float, 2)` cleanly while PostgreSQL required explicit `::numeric` casts?**
- **Short:** In PostgreSQL 16, `EXTRACT(EPOCH FROM ...)` and `stddev_pop()` can yield `double precision`, and PG only defines 2-arg `round(numeric, integer)` — explicitly casting `round(cast(... as numeric), 2)` in queries `34` and `51` ensured compatibility across both DuckDB and PostgreSQL.

**Q56. Explain Query 30 & the Live Delayed Refund Demo (`net_settled` vs `gross_revenue`).**
- **Short:** When a `$75` partial refund arrives 4 days after a `$250` completed order, joining payment/refund aggregates at order grain before summing ensures `gross_order_revenue = $250`, `captured_payments = $250`, `delayed_refund = $75`, `net_cash_settled = $175` — and replaying the batch never double-counts the refund.

**Q57. How does `dim_locations` leverage dbt Seeds?**
- **Short:** `dbt_project/seeds/country_tax_rates.csv` provides statutory VAT/sales tax reference rates and region mappings joined against customer/store cities in `dim_locations` and audited against effective collected tax in Query 17.

**Q58. Explain how `Snowflake Time Travel` + `Zero-Copy Cloning` help QA workflows.**
- **Short:** `CREATE DATABASE ENTERPRISE_LAKEHOUSE_QA CLONE ENTERPRISE_LAKEHOUSE_DEV` gives QA an isolated copy of production/dev tables in seconds with zero duplicated storage until blocks diverge, while `AT(OFFSET => -900)` lets analysts query pre-bug states cleanly.

**Q59. How do dbt source freshness checks work?**
- **Short:** `sources.yml` configures `loaded_at_field` and `warn_after: 24h / error_after: 72h` across core and event/refund tables; `dbt source freshness` fails CI if pipeline ingestion stalls.

**Q60. What do your 40+ dbt tests assert beyond `unique` and `not_null`?**
- **Short:** Relationships across 8 facts & 9 dims, `accepted_values`, `non_negative_amount`, `no_overlapping_scd_intervals`, line-item-to-header subtotal parity, payment capture bounds, and Gold-to-Mart aggregate parity.

**Q61. Explain how Query 46 performs point-in-time historical attribution.**
- **Short:** Joining `fact_orders.order_timestamp BETWEEN scd.valid_from AND COALESCE(scd.valid_to, '9999-12-31')` recovers the exact customer tier/segment active at purchase time rather than leaking future VIP upgrades backward.

**Q62. Why test all 52 analytical SQL queries against DuckDB in unit tests AND PostgreSQL in integration CI?**
- **Short:** DuckDB runs all 52 queries in <2 seconds in unit CI without containers, catching SQL/schema regressions immediately, while `integration-ci.yml` verifies true PostgreSQL 16 execution parity.

---

## Section E: Power BI, Terraform IaC, Benchmarks & CI/CD (Q63–Q75)

**Q63. Why store `powerbi/model.bim`, `.dax`, and `.pq` instead of creating a `.pbix` file programmatically?**
- **Short:** `.pbix` files are opaque binary archives whose internal layout is undocumented; generating a fake `.pbix` produces a corrupt file, whereas TMSL `model.bim`, DAX measures, Power Query M, and PBIP specs are diffable, code-reviewable, and directly importable into Tabular Editor / Power BI Desktop.

**Q64. How did you verify the live Streamlit dashboard UI beyond unit tests?**
- **Short:** `scripts/capture_dashboard_screenshots.py` boots headless `streamlit run dashboard/app.py`, waits for metrics to render using Playwright Chromium, and saves PNG screenshots of live tabs to `docs/screenshots/`.

**Q65. Why replace Vega-Lite `st.line_chart` with `matplotlib` `st.pyplot` during headless capture?**
- **Short:** In headless Chromium capture under short settle timeouts, client-side Vega-Lite `<canvas>` elements across inactive tabs stayed in skeleton state or triggered locator timeouts; server-rendered Matplotlib figures (`Agg`) render crisp PNG axes directly inside `<img>` tags with deterministic layout and zero truncation.

**Q66. What Terraform error did you encounter with `Snowflake-Labs/snowflake` and `azurerm v4`?**
- **Short:** `terraform init` warned that `Snowflake-Labs/snowflake` moved to `snowflakedb/snowflake` and child module `modules/snowflake` needed its own `versions.tf` so Terraform wouldn't default to non-existent `hashicorp/snowflake`; additionally `azurerm v4` deprecated `enable_rbac_authorization` in favor of `rbac_authorization_enabled` and `snowflake_resource_monitor` required `start_timestamp`.

**Q67. How does Terraform prevent runaway cloud costs?**
- **Short:** Dedicated `azurerm_consumption_budget_resource_group` (80% actual / 100% forecasted alerts), `snowflake_resource_monitor`, `daily_quota_gb` caps on Log Analytics (`1 GB/day` dev), LRS vs GRS environment tiering, and `AUTO_SUSPEND = 60`.

**Q68. Why skip the 10M-row benchmark locally while executing 10K, 100K, and 1M?**
- **Short:** The Windows development host has `7.84 GB` total physical RAM (`<1 GB` free during JVM runs); running 10M rows in local-mode Spark risks driver/OS thrashing and OOM, so `benchmarks/run_benchmarks.py` runs 10K/100K/1M cleanly and logs the explicit hardware constraint for 10M.

**Q69. How are benchmark numbers guaranteed authentic?**
- **Short:** `benchmarks/run_benchmarks.py` captures hardware metadata dynamically (`psutil`, `platform`), runs real DuckDB + PySpark + Delta operations, asserts financial reconciliation parity on every run, and outputs raw CSV/JSON (`benchmarks/results/`) from which `generate_charts.py` plots figures.

**Q70. How do GitHub Actions PR CI and Integration CI differ?**
- **Short:** `pr-ci.yml` runs fast lint, Compose syntax, Terraform `fmt`/`validate`, `dbt parse` (both Postgres & isolated Snowflake venv), and unit tests + coverage; `integration-ci.yml` spins up `postgres:16-alpine` and an isolated Apache Airflow 2.10.4 venv to run real database, dbt lifecycle (`build`, `snapshot`, `docs`), 52 PG queries, retry, and backfill checks.

**Q71. How does Airflow DAG testing handle Python 3.12 compatibility (`3.11` for Airflow vs `3.12` for app)?**
- **Short:** Official `apache-airflow==2.10.4` constraints target Python 3.11 in production/CI while local dev/Spark runs Python 3.12; `integration-ci.yml` tests Airflow cleanly on `python-version: "3.11"` without polluting the Python 3.12 Spark/dbt venv.

**Q72. What telemetry proves the warehouse loader batching vs `collect()` improvement?**
- **Short:** Measured latency, batch chunk counts, and driver heap RSS metrics saved in `benchmarks/results/benchmark_results.csv`, showing constant bounded chunk sizes (`5,000` rows/chunk) instead of full materialization.

**Q73. What security checks prevent credential leakage across Git & CI?**
- **Short:** `.env`, `*.pem`, `*.key`, `*.tfstate*`, `.terraform/`, and `data/*` (except tiny `data/sample/`) are gitignored; ADF and Terraform reference Key Vault and Managed Identities; `pr-ci.yml` uses `permissions: contents: read` without exposing cloud secrets to PRs.

**Q74. How would you scale this pipeline to 100M+ rows in production Azure + Snowflake?**
- **Short:** Move Spark from `local[*]` to Azure Databricks multi-node Photon job clusters reading Auto Loader (`cloudFiles`) streams into Z-Ordered/Liquid-Clustered Delta tables, replace JSONL warehouse staging with Databricks -> ADLS Parquet export -> Snowpipe / `COPY INTO` on `MEDIUM` Snowflake multi-cluster warehouses, and partition incremental dbt marts on `order_date`.

**Q75. Walk through a 3-minute live demo script for an interview.**
1. Show end-to-end Mermaid diagram & repository layout (`README.md`).
2. Run `python -m benchmarks.run_benchmarks --scales 10000` or show `late_refund_demo.json` proving customer update + `$75` delayed refund reconciliation without double-counting.
3. Open `dashboard/app.py` (`streamlit run dashboard/app.py`), filter by country/channel, show masked PII in Customer Cohorts tab and reconciliation metrics in Pipeline Audit tab.
4. Show `azure/adf/pipelines/pl_master_orchestration.json` (metadata-driven ForEach), `snowflake/05_streams_and_tasks.sql` / `06_dynamic_tables.sql`, `dbt_project/macros/cross_db_macros.sql`, and green GitHub Actions checks (`pr-ci.yml` + `integration-ci.yml`).

---

## Real Failures Encountered & Fixes Applied During Engineering

1. **Docker Desktop Blocked on Host (`VirtualizationFirmwareEnabled = False`):** Could not start local Postgres/Airflow Docker containers. *Resolution:* Built full DuckDB/file-staging local tests plus live `postgres:16-alpine` + `apache-airflow==2.10.4` execution in `.github/workflows/integration-ci.yml` and marked local vs CI verification boundaries honestly.
2. **Delta CDF Error on Version 0 (`DELTA_MISSING_CHANGE_DATA`):** Enabling `delta.enableChangeDataFeed` via `ALTER TABLE` after initial save caused `startingVersion=0` reads to fail. *Resolution:* Temporarily set `spark.databricks.delta.properties.defaults.enableChangeDataFeed=true` prior to creating CDF-enabled Silver tables.
3. **Playwright Screenshot Capture Skeletons:** Initial Streamlit `st.line_chart` rendered empty `<canvas>` placeholders under headless timing. *Resolution:* Switched dashboard visuals to server-rendered Matplotlib (`Agg`) `st.pyplot` figures and waited for `[data-testid="stMetric"]` with settled layout (`1600x960`).
4. **Terraform Registry Migration & v4 Schema Drift:** `Snowflake-Labs/snowflake` migrated to `snowflakedb/snowflake`, child modules required explicit `versions.tf`, `azurerm` v4 renamed `enable_rbac_authorization` -> `rbac_authorization_enabled`, and `snowflake_resource_monitor` required `start_timestamp`. *Resolution:* Fixed module declarations and verified `terraform fmt` + `terraform validate` cleanly across `dev`, `test`, and `prod`.
5. **PySpark Windows Python 3.12 Worker Crash (`createDataFrame`):** Python worker socket exits on Windows PySpark 3.5.3 + Python 3.12. *Resolution:* Kept all ingestion/Silver/benchmark data generation pure-file JSONL/Parquet so Catalyst JVM handles parsing/joins natively.
