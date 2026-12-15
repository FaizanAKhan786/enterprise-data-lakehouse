# Terraform Infrastructure as Code — Azure & Snowflake Lakehouse

## Module Architecture & Deployment Order
1. `modules/resource_group`: Resource Group + monthly Azure Consumption Budget alerts (80% actual, 100% forecasted).
2. `modules/storage_adls`: Hierarchical Namespace (ADLS Gen2) storage account with `raw`, `bronze`, `silver`, `gold`, `quarantine`, `archive`, and `snowflake-export` filesystems + 30d/90d Cool/Archive lifecycle rules.
3. `modules/key_vault`: RBAC-enabled Azure Key Vault (`soft_delete_retention_days = 30`).
4. `modules/data_factory`: Azure Data Factory with SystemAssigned Managed Identity and least-privilege RBAC grants to ADLS & Key Vault.
5. `modules/databricks`: Premium Azure Databricks Workspace + Access Connector with ADLS role assignment for Unity Catalog External Locations.
6. `modules/monitoring`: Log Analytics Workspace (`1 GB/day` daily quota cap) + ADF diagnostic logs.
7. `modules/snowflake`: Snowflake database, schemas, auto-suspending warehouse (`AUTO_SUSPEND = 60`), and monthly Resource Monitor.

## Environments
- `terraform/environments/dev` — $75/mo Azure cap, LRS storage, XS Snowflake warehouse (25 credits/mo).
- `terraform/environments/test` — $150/mo Azure cap, ZRS storage, S Snowflake warehouse (50 credits/mo).
- `terraform/environments/prod` — $500/mo Azure cap, GRS storage, purge protection enabled, 30-day Time Travel (150 credits/mo).

## Validation & Clean Teardown Commands
```powershell
terraform fmt -check -recursive terraform
terraform -chdir=terraform/environments/dev init -backend=false
terraform -chdir=terraform/environments/dev validate

# Teardown (always verify plan before destroying in authorized environments)
terraform -chdir=terraform/environments/dev plan -destroy
# terraform -chdir=terraform/environments/dev destroy
```
