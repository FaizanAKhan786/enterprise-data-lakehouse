terraform {
  required_version = ">= 1.6.0"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
    snowflake = {
      source  = "snowflakedb/snowflake"
      version = "~> 0.99"
    }
  }
}

provider "azurerm" {
  features {
    key_vault {
      purge_soft_delete_on_destroy = false
    }
  }
}

provider "snowflake" {
  organization_name = var.snowflake_organization
  account_name      = var.snowflake_account
}

locals {
  tags = {
    project     = "enterprise-retail-lakehouse"
    environment = var.environment
    managed_by  = "terraform"
    owner       = "data-engineering"
    cost_center = "cc-analytics-prod"
  }
}

module "resource_group" {
  source              = "../../modules/resource_group"
  resource_group_name = "rg-lakehouse-${var.environment}"
  location            = var.location
  monthly_budget_usd  = var.monthly_budget_usd
  budget_alert_emails = var.budget_alert_emails
  tags                = local.tags
}

module "storage_adls" {
  source               = "../../modules/storage_adls"
  storage_account_name = "stlakehouse${var.environment}786"
  resource_group_name  = module.resource_group.name
  location             = module.resource_group.location
  replication_type     = var.storage_replication
  raw_retention_days   = var.raw_retention_days
  tags                 = local.tags
}

module "key_vault" {
  source                   = "../../modules/key_vault"
  key_vault_name           = "kv-lakehouse-${var.environment}-786"
  resource_group_name      = module.resource_group.name
  location                 = module.resource_group.location
  purge_protection_enabled = true
  tags                     = local.tags
}

module "data_factory" {
  source                 = "../../modules/data_factory"
  data_factory_name      = "adf-lakehouse-${var.environment}"
  resource_group_name    = module.resource_group.name
  location               = module.resource_group.location
  storage_account_id     = module.storage_adls.storage_account_id
  key_vault_id           = module.key_vault.key_vault_id
  public_network_enabled = false
  tags                   = local.tags
}

module "databricks" {
  source              = "../../modules/databricks"
  workspace_name      = "dbw-lakehouse-${var.environment}"
  resource_group_name = module.resource_group.name
  location            = module.resource_group.location
  storage_account_id  = module.storage_adls.storage_account_id
  tags                = local.tags
}

module "monitoring" {
  source              = "../../modules/monitoring"
  log_analytics_name  = "law-lakehouse-${var.environment}"
  resource_group_name = module.resource_group.name
  location            = module.resource_group.location
  data_factory_id     = module.data_factory.data_factory_id
  retention_in_days   = 90
  daily_quota_gb      = 5.0
  tags                = local.tags
}

module "snowflake" {
  source               = "../../modules/snowflake"
  environment          = var.environment
  database_name        = "ENTERPRISE_LAKEHOUSE_${upper(var.environment)}"
  warehouse_name       = "TRANSFORM_${upper(var.environment)}_WH"
  warehouse_size       = var.snowflake_warehouse_size
  retention_days       = 30
  max_clusters         = 3
  monthly_credit_quota = var.snowflake_credit_quota
}
