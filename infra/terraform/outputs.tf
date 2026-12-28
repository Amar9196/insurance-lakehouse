output "landing_bucket" {
  value = aws_s3_bucket.landing.id
}

output "lake_bucket" {
  value = aws_s3_bucket.lake.id
}

output "kinesis_streams" {
  value = { for k, s in aws_kinesis_stream.streams : k => s.arn }
}

output "kinesis_role_arn" {
  value = var.enable_kinesis ? aws_iam_role.kinesis_access[0].arn : null
}
