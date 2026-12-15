locals {
  containers = toset(["raw", "bronze", "silver", "gold", "quarantine", "archive", "snowflake-export"])
}

resource "azurerm_storage_account" "adls" {
  name                            = var.storage_account_name
  resource_group_name             = var.resource_group_name
  location                        = var.location
  account_tier                    = "Standard"
  account_replication_type        = var.replication_type
  account_kind                    = "StorageV2"
  is_hns_enabled                  = true
  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false
  shared_access_key_enabled       = false
  tags                            = var.tags
}

resource "azurerm_storage_data_lake_gen2_filesystem" "zones" {
  for_each           = local.containers
  name               = each.key
  storage_account_id = azurerm_storage_account.adls.id
}

resource "azurerm_storage_management_policy" "lifecycle" {
  storage_account_id = azurerm_storage_account.adls.id

  rule {
    name    = "archive-raw-and-quarantine"
    enabled = true
    filters {
      prefix_match = ["raw/", "archive/", "quarantine/"]
      blob_types   = ["blockBlob"]
    }
    actions {
      base_blob {
        tier_to_cool_after_days_since_modification_greater_than    = 30
        tier_to_archive_after_days_since_modification_greater_than = 90
        delete_after_days_since_modification_greater_than          = var.raw_retention_days
      }
    }
  }
}
