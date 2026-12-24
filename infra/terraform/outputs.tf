output "landing_bucket" {
  value = aws_s3_bucket.landing.id
}

output "lake_bucket" {
  value = aws_s3_bucket.lake.id
}

output "uc_role_arn" {
  value = aws_iam_role.uc_access.arn
}

output "kinesis_streams" {
  value = { for k, s in aws_kinesis_stream.streams : k => s.arn }
}
