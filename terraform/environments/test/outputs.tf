output "adls_dfs_endpoint" {
  value = module.storage_adls.primary_dfs_endpoint
}

output "databricks_workspace_url" {
  value = module.databricks.workspace_url
}

output "snowflake_database" {
  value = module.snowflake.database_name
}
