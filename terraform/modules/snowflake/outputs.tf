output "database_name" {
  value = snowflake_database.lakehouse.name
}

output "warehouse_name" {
  value = snowflake_warehouse.compute.name
}
