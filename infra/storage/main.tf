# Private raw archive S3 bucket for Transit Grade.
# prod sets prevent_destroy = true with permanent retention (no object deletion rules).
# test is destroyable (force_destroy = true) and auto-expires objects after 7 days.

resource "aws_s3_bucket" "archive_prod" {
  count  = var.environment == "prod" ? 1 : 0
  bucket = var.archive_bucket_name

  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_s3_bucket" "archive_ephemeral" {
  count         = var.environment != "prod" ? 1 : 0
  bucket        = var.archive_bucket_name
  force_destroy = true
}

locals {
  bucket_id  = var.environment == "prod" ? aws_s3_bucket.archive_prod[0].id : aws_s3_bucket.archive_ephemeral[0].id
  bucket_arn = var.environment == "prod" ? aws_s3_bucket.archive_prod[0].arn : aws_s3_bucket.archive_ephemeral[0].arn
}

resource "aws_s3_bucket_ownership_controls" "archive" {
  bucket = local.bucket_id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_public_access_block" "archive" {
  bucket                  = local.bucket_id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "archive" {
  bucket = local.bucket_id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "archive" {
  bucket = local.bucket_id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "archive" {
  bucket = local.bucket_id

  rule {
    id     = "abort-incomplete-multipart-uploads"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }

  dynamic "rule" {
    for_each = var.environment == "test" ? [1] : []

    content {
      id     = "expire-test-objects"
      status = "Enabled"

      filter {}

      expiration {
        days = var.test_object_expiration_days
      }

      noncurrent_version_expiration {
        noncurrent_days = var.test_object_expiration_days
      }
    }
  }
}

data "aws_iam_policy_document" "archive_tls_only" {
  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    resources = [
      local.bucket_arn,
      "${local.bucket_arn}/*",
    ]

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_s3_bucket_policy" "archive" {
  bucket = local.bucket_id
  policy = data.aws_iam_policy_document.archive_tls_only.json
}
