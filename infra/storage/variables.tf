variable "aws_region" {
  description = "AWS Region for the archive bucket (must match your AWS project's selected Region)."
  type        = string
  default     = "us-east-2"
}

variable "environment" {
  description = "Deployment environment ('prod' or 'test')."
  type        = string

  validation {
    condition     = contains(["prod", "test"], var.environment)
    error_message = "environment must be either 'prod' or 'test'."
  }
}

variable "archive_bucket_name" {
  description = "Globally unique S3 bucket name for the private raw GTFS-RT and GTFS archive."
  type        = string
}

variable "test_object_expiration_days" {
  description = "Days before objects expire automatically in the test environment."
  type        = number
  default     = 7
}
