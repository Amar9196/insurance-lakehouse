variable "region" {
  type    = string
  default = "us-east-1"
}

variable "name_prefix" {
  description = "Prefix for globally unique S3 bucket names"
  type        = string
}

variable "databricks_account_id" {
  description = "Databricks account ID, used as the external ID in the IAM trust policy"
  type        = string
}

variable "unity_catalog_trust_principal" {
  description = "AWS principal ARN that Databricks Unity Catalog assumes the role from. See Databricks docs for the current value."
  type        = string
}

variable "budget_limit_usd" {
  type    = number
  default = 25
}

variable "budget_email" {
  type = string
}
