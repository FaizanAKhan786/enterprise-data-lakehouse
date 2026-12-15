variable "resource_group_name" {
  type        = string
  description = "Azure Resource Group name for the lakehouse environment."
}

variable "location" {
  type        = string
  description = "Azure region (e.g., eastus2, westeurope)."
}

variable "monthly_budget_usd" {
  type        = number
  description = "Monthly spending budget cap in USD."
}

variable "budget_start_date" {
  type        = string
  description = "First day of the budget period (YYYY-MM-01T00:00:00Z)."
  default     = "2026-12-01T00:00:00Z"
}

variable "budget_alert_emails" {
  type        = list(string)
  description = "Email recipients notified on budget thresholds."
}

variable "tags" {
  type    = map(string)
  default = {}
}
