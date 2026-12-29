variable "region" {
  type    = string
  default = "us-east-1"
}

variable "name_prefix" {
  description = "Prefix for globally unique S3 bucket names"
  type        = string
}

variable "budget_limit_usd" {
  type    = number
  default = 25
}

variable "budget_email" {
  type = string
}

variable "landing_expiration_days" {
  description = "Days before landing files expire. A full refresh of bronze only replays files still in the bucket."
  type        = number
  default     = 14
}

variable "enable_kinesis" {
  description = "Create the Kinesis streams. Provisioned shards cost about $0.015 per shard-hour, so enable only while streaming."
  type        = bool
  default     = false
}

variable "unity_catalog_master_role_arn" {
  description = "Databricks Unity Catalog master role that assumes the Kinesis access role (static value from the Databricks docs)."
  type        = string
  default     = "arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL"
}

variable "kinesis_role_external_id" {
  description = "External ID of the Databricks service credential. Use 0000 until the credential exists."
  type        = string
  default     = "0000"
}
