output "adls_dfs_endpoint" {
  value = module.storage_adls.primary_dfs_endpoint
}

output "databricks_workspace_url" {
  value = module.databricks.workspace_url
}

output "data_factory_id" {
  value = module.data_factory.data_factory_id
}

output "snowflake_database" {
  value = module.snowflake.database_name
}
