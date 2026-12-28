variable "aws_region" {
  description = "AWS Region for the Terraform state bucket (must match your AWS project's selected Region)."
  type        = string
  default     = "us-east-2"
}

variable "state_bucket_name" {
  description = "Globally unique S3 bucket name for Terraform remote state."
  type        = string
}
