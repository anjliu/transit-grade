terraform {
  required_version = ">= 1.10"

  backend "s3" {}

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.23"
    }
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = "transit-grade"
      Environment = var.environment
      ManagedBy   = "terraform"
      Stack       = "collector"
    }
  }
}
