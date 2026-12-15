output "workspace_url" {
  value = azurerm_databricks_workspace.this.workspace_url
}

output "access_connector_id" {
  value = azurerm_databricks_access_connector.unity_catalog.id
}
