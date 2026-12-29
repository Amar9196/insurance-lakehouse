locals {
  landing_bucket = "${var.name_prefix}-ins-lake-landing"
  lake_bucket    = "${var.name_prefix}-ins-lake-uc"
}

# ---------- S3 ----------
resource "aws_s3_bucket" "landing" {
  bucket = local.landing_bucket
}

resource "aws_s3_bucket" "lake" {
  bucket = local.lake_bucket
}

resource "aws_s3_bucket_versioning" "this" {
  for_each = { landing = aws_s3_bucket.landing.id, lake = aws_s3_bucket.lake.id }
  bucket   = each.value
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "this" {
  for_each = { landing = aws_s3_bucket.landing.id, lake = aws_s3_bucket.lake.id }
  bucket   = each.value
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "this" {
  for_each                = { landing = aws_s3_bucket.landing.id, lake = aws_s3_bucket.lake.id }
  bucket                  = each.value
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "landing" {
  bucket = aws_s3_bucket.landing.id
  rule {
    id     = "expire-landing-files"
    status = "Enabled"
    filter {}
    expiration {
      days = var.landing_expiration_days
    }
    noncurrent_version_expiration {
      noncurrent_days = 7
    }
  }
}

# ---------- Kinesis ----------
resource "aws_kinesis_stream" "streams" {
  for_each         = var.enable_kinesis ? toset(["claim-events", "telematics-events"]) : toset([])
  name             = each.key
  shard_count      = 1
  retention_period = 24
  encryption_type  = "KMS"
  kms_key_id       = "alias/aws/kinesis"
}

# The IAM role for Unity Catalog is not managed here. Databricks creates it, together with the
# storage credential and the external location, through the automated setup in Catalog Explorer
# (see docs/AWS_SETUP.md). The buckets below must exist first.

# ---------- Cost guardrail ----------
resource "aws_budgets_budget" "monthly" {
  name         = "insurance-lakehouse-monthly"
  budget_type  = "COST"
  limit_amount = tostring(var.budget_limit_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 40
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.budget_email]
  }
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.budget_email]
  }
}

# ---------- IAM role for Databricks to read Kinesis (Unity Catalog service credential) ----------
# Created only while Kinesis is enabled. Two-step setup, as for storage credentials:
#   1. apply with kinesis_role_external_id = "0000"
#   2. create the service credential in Databricks with this role's ARN, copy its external ID,
#      set kinesis_role_external_id and apply again.
data "aws_caller_identity" "current" {}

locals {
  kinesis_role_name = "databricks-kinesis-access"
  kinesis_role_arn  = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${local.kinesis_role_name}"
}

data "aws_iam_policy_document" "kinesis_trust" {
  count = var.enable_kinesis ? 1 : 0

  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "AWS"
      identifiers = [var.unity_catalog_master_role_arn]
    }
    condition {
      test     = "StringEquals"
      variable = "sts:ExternalId"
      values   = [var.kinesis_role_external_id]
    }
  }

  # Unity Catalog requires the role to be able to assume itself.
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"]
    }
    condition {
      test     = "ArnEquals"
      variable = "aws:PrincipalArn"
      values   = [local.kinesis_role_arn]
    }
  }
}

resource "aws_iam_role" "kinesis_access" {
  count              = var.enable_kinesis ? 1 : 0
  name               = local.kinesis_role_name
  assume_role_policy = data.aws_iam_policy_document.kinesis_trust[0].json
}

data "aws_iam_policy_document" "kinesis_access" {
  count = var.enable_kinesis ? 1 : 0

  statement {
    actions = [
      "kinesis:DescribeStream",
      "kinesis:DescribeStreamSummary",
      "kinesis:GetRecords",
      "kinesis:GetShardIterator",
      "kinesis:ListShards",
    ]
    resources = [for s in aws_kinesis_stream.streams : s.arn]
  }
  # SubscribeToShard (enhanced fan-out) is authorized on consumer ARNs, not on the stream ARN.
  statement {
    actions   = ["kinesis:SubscribeToShard"]
    resources = [for s in aws_kinesis_stream.streams : "${s.arn}/consumer/*"]
  }
  # ListStreams does not support resource-level permissions.
  statement {
    actions   = ["kinesis:ListStreams"]
    resources = ["*"]
  }
  statement {
    actions   = ["sts:AssumeRole"]
    resources = [local.kinesis_role_arn]
  }
}

resource "aws_iam_role_policy" "kinesis_access" {
  count  = var.enable_kinesis ? 1 : 0
  name   = "kinesis-read"
  role   = aws_iam_role.kinesis_access[0].id
  policy = data.aws_iam_policy_document.kinesis_access[0].json
}
