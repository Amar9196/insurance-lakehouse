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
