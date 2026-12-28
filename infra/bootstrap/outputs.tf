output "state_bucket_name" {
  description = "S3 bucket name to put in envs/*.backend.hcl."
  value       = aws_s3_bucket.tfstate.id
}

output "state_bucket_arn" {
  description = "ARN of the Terraform remote state bucket."
  value       = aws_s3_bucket.tfstate.arn
}
