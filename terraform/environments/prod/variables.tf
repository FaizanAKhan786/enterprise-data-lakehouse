variable "environment" {
  type    = string
  default = "prod"
}

variable "location" {
  type    = string
  default = "eastus2"
}

variable "monthly_budget_usd" {
  type    = number
  default = 500
}

variable "budget_alert_emails" {
  type    = list(string)
  default = ["platform-alerts@example.com"]
}

variable "storage_replication" {
  type    = string
  default = "GRS"
}

variable "raw_retention_days" {
  type    = number
  default = 365
}

variable "snowflake_organization" {
  type    = string
  default = "example_org"
}

variable "snowflake_account" {
  type    = string
  default = "example_account"
}

variable "snowflake_warehouse_size" {
  type    = string
  default = "MEDIUM"
}

variable "snowflake_credit_quota" {
  type    = number
  default = 150
}
