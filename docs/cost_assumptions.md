# Cloud Deployment & Cost Controls

## Cost Safeguards

1. **Azure Consumption Budgets (`terraform/modules/resource_group`):** Monthly budget caps (`$75` dev, `$150` test, `$500` prod) with alerts at 80% actual and 100% forecasted spend.
2. **ADLS Gen2 Lifecycle Policies (`terraform/modules/storage_adls`):** Moves `raw/`, `archive/`, and `quarantine/` data to Cool at 30 days, Archive at 90 days, and expires blobs after environment retention (`90d` dev, `365d` prod).
3. **Snowflake Resource Monitors & Auto-Suspend (`snowflake/01_warehouses_databases_schemas.sql`):** Warehouses start suspended (`INITIALLY_SUSPENDED = TRUE`), auto-suspend after `60s` (`INGESTION_WH`, `TRANSFORM_WH`) or `120s` (`BI_REPORTING_WH`), and bind `LAKEHOUSE_MONTHLY_CAP` (`100` credits/mo, suspend at 100%).
4. **Log Analytics Quota (`terraform/modules/monitoring`):** Capped at `1 GB/day` in dev with `30d` retention.

## Estimated Monthly List Pricing (Dev Profile)

| Component | Dev Estimate | Cost Control |
| :--- | :--- | :--- |
| ADLS Gen2 LRS (`<100 GB` hot/cool) | ~$2–$5 / mo | Lifecycle Cool/Archive + `raw` expiry |
| Azure Data Factory (1 daily batch) | ~$5–$15 / mo | Single metadata-driven `ForEach` orchestration |
| Azure Databricks Jobs Compute | ~$15–$40 / mo | Ephemeral job clusters with auto-termination |
| Snowflake `X-SMALL` Warehouses (`25` credits cap) | ~$20–$60 / mo | `AUTO_SUSPEND = 60s` + Resource Monitor |
| Azure Key Vault & Log Analytics (`1 GB/day` cap) | ~$1–$5 / mo | Daily ingestion cap + RBAC secret access |

*Estimates reflect public list pricing ranges under the configured caps rather than live billing telemetry.*

## Deployment & Teardown Order

### Deploy

```powershell
# 1. Provision Azure and Snowflake resources
terraform fmt -check -recursive terraform
terraform -chdir=terraform/environments/dev init
terraform -chdir=terraform/environments/dev apply

# 2. Deploy ADF pipelines & Databricks Asset Bundle
pwsh ./azure/adf/deploy_adf.ps1 -Environment dev -ResourceGroup rg-lakehouse-dev -DataFactoryName adf-lakehouse-dev
databricks bundle deploy -t dev --var="adls_root=abfss://silver@stlakehousedev786.dfs.core.windows.net"

# 3. Bootstrap Snowflake objects & run dbt
python -m snowflake.deploy_snowflake --execute
dbt build --project-dir dbt_project --profiles-dir dbt_project --target snowflake
```

### Teardown

```powershell
# Pause scheduled ADF triggers before destroying infrastructure
terraform -chdir=terraform/environments/dev plan -destroy
terraform -chdir=terraform/environments/dev destroy
```
