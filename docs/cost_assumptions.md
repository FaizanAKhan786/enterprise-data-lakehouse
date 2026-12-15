# Cloud Setup, Cost Assumptions & Clean Teardown Guide

## Cost Control Safeguards Implemented
1. **Terraform Azure Budgets (`terraform/modules/resource_group`):** Monthly cost cap (`$75` dev, `$150` test, `$500` prod) triggering email alerts at 80% actual and 100% forecasted spend.
2. **ADLS Gen2 Lifecycle Policies (`terraform/modules/storage_adls`):** Auto-tiers `raw/`, `archive/`, and `quarantine/` blobs to Cool at 30 days, Archive at 90 days, and expires blobs after environment retention (`90d` dev, `365d` prod).
3. **Snowflake Resource Monitors & Auto-Suspend (`snowflake/01_warehouses_databases_schemas.sql`):** Warehouses initialize suspended (`INITIALLY_SUSPENDED = TRUE`), auto-suspend after `60s` (`INGESTION_WH`, `TRANSFORM_WH`) or `120s` (`BI_REPORTING_WH`), and bind `LAKEHOUSE_MONTHLY_CAP` (`100` credits/mo, suspend at 100%).
4. **Log Analytics Quota Cap (`terraform/modules/monitoring`):** Capped at `1 GB/day` in dev (`30d` retention).

## Cloud Monthly Cost Estimates (Illustrative List Pricing Only — Not Measured Billing)

| Component | Dev Profile (Estimated List Range) | Cost Optimization Mechanism |
| :--- | :--- | :--- |
| ADLS Gen2 LRS (`<100 GB` hot/cool) | **~$2–$5 / mo (estimate)** | Lifecycle Cool/Archive + `raw` expiry |
| Azure Data Factory (1 daily scheduled batch) | **~$5–$15 / mo (estimate)** | Single metadata-driven `ForEach` orchestration |
| Azure Databricks Jobs Compute (Photon small/dev) | **~$15–$40 / mo (estimate)** | Ephemeral job clusters (`autoscale` / auto-terminate) |
| Snowflake `X-SMALL` Warehouses (`25` credits cap) | **~$20–$60 / mo (estimate)** | `AUTO_SUSPEND = 60s` + Resource Monitor |
| Azure Key Vault & Log Analytics (`1 GB/day` cap) | **~$1–$5 / mo (estimate)** | Low-volume secret reads + daily ingestion cap |

*Note: No paid Azure or Snowflake resources were provisioned in this project; values above are public-pricing configuration assumptions rather than live cloud invoice measurements.*

## Step-by-Step Cloud Deployment & Teardown

### Deployment Order (Authorized Environment Only)
```powershell
# 1. Validate & deploy Azure + Snowflake infrastructure
terraform fmt -check -recursive terraform
terraform -chdir=terraform/environments/dev init
terraform -chdir=terraform/environments/dev apply

# 2. Deploy ADF pipelines & Databricks Asset Bundle
pwsh ./azure/adf/deploy_adf.ps1 -Environment dev -ResourceGroup rg-lakehouse-dev -DataFactoryName adf-lakehouse-dev
databricks bundle deploy -t dev --var="adls_root=abfss://silver@stlakehousedev786.dfs.core.windows.net"

# 3. Bootstrap Snowflake objects & run dbt against Snowflake
python -m snowflake.deploy_snowflake --execute
dbt build --project-dir dbt_project --profiles-dir dbt_project --target snowflake
```

### Clean Teardown
```powershell
# Pause ADF schedule trigger first to prevent in-flight runs
# Drop QA clones & optional Snowflake databases if ephemeral
terraform -chdir=terraform/environments/dev plan -destroy
terraform -chdir=terraform/environments/dev destroy
```
