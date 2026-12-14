resource "snowflake_database" "lakehouse" {
  name                        = var.database_name
  data_retention_time_in_days = var.retention_days
  comment                     = "Enterprise Retail Lakehouse (${var.environment})"
}

resource "snowflake_schema" "schemas" {
  for_each = toset(["RAW", "STAGING", "MARTS", "GOVERNANCE"])
  database = snowflake_database.lakehouse.name
  name     = each.key
}

resource "snowflake_warehouse" "compute" {
  name                = var.warehouse_name
  warehouse_size      = var.warehouse_size
  auto_suspend        = 60
  auto_resume         = true
  initially_suspended = true
  max_cluster_count   = var.max_clusters
  min_cluster_count   = 1
  scaling_policy      = "ECONOMY"
}

resource "snowflake_resource_monitor" "monthly" {
  name            = "${var.warehouse_name}_MONITOR"
  credit_quota    = var.monthly_credit_quota
  frequency       = "MONTHLY"
  start_timestamp = "IMMEDIATELY"
  notify_triggers = [75, 90]
  suspend_trigger = 100
}
