output "archive_bucket_name" {
  description = "Name of the private raw archive S3 bucket."
  value       = local.bucket_id
}

output "archive_bucket_arn" {
  description = "ARN of the private raw archive S3 bucket."
  value       = local.bucket_arn
}
