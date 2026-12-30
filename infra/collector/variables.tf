variable "aws_region" {
  description = "AWS Region for the collector EC2 instance (must match your AWS project's selected Region)."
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
  description = "Name of the private raw archive S3 bucket provisioned by infra/storage."
  type        = string
}

variable "instance_type" {
  description = "ARM64 EC2 instance type. Start with t4g.nano; bump to t4g.micro if test shows tight memory."
  type        = string
  default     = "t4g.nano"
}

variable "root_volume_size_gb" {
  description = "Encrypted gp3 root EBS volume size in GiB (holds OS, Docker image, 1 GiB swap, and local S3 outage buffer)."
  type        = number
  default     = 16
}

variable "collector_image" {
  description = "Full ARM64 container image URI to pull and run (e.g., ghcr.io/anjliu/transit-grade-collector:v0.1.0)."
  type        = string
}

variable "alert_email" {
  description = "Email address subscribed to SNS alerts when uploads stop. Pass via gitignored *.tfvars, never commit."
  type        = string
  sensitive   = true
}

variable "collector_user_agent" {
  description = "User-Agent sent to transit feeds, including a contact address. Pass via gitignored *.tfvars."
  type        = string
  default     = "transit-grade-collector/0.1"
}

variable "cloudwatch_namespace" {
  description = "CloudWatch custom metric namespace emitted by the collector."
  type        = string
  default     = "TransitGrade/Collector"
}

variable "alarm_missing_periods" {
  description = "Consecutive 5-minute windows without a BundleUploaded heartbeat before alarming (4 = 20 minutes)."
  type        = number
  default     = 4
}
