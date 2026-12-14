variable "environment" {
  type = string
}

variable "database_name" {
  type = string
}

variable "warehouse_name" {
  type = string
}

variable "warehouse_size" {
  type    = string
  default = "X-SMALL"
}

variable "retention_days" {
  type    = number
  default = 7
}

variable "max_clusters" {
  type    = number
  default = 1
}

variable "monthly_credit_quota" {
  type    = number
  default = 50
}
