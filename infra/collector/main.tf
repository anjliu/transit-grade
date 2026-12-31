# Disposable ARM64 EC2 collector stack (write-only IAM role, zero inbound ports,
# Session Manager access, Docker container on AL2023 + 1 GiB swap, CloudWatch + SNS alarm).

data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
}

data "aws_ssm_parameter" "al2023_arm64" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64"
}

locals {
  name_prefix        = "transit-grade-collector-${var.environment}"
  archive_bucket_arn = "arn:aws:s3:::${var.archive_bucket_name}"
}

# --- IAM: Write-only S3 PutObject + SSM Session Manager + scoped CloudWatch PutMetricData ---

data "aws_iam_policy_document" "ec2_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "collector" {
  name               = "${local.name_prefix}-role"
  assume_role_policy = data.aws_iam_policy_document.ec2_assume_role.json
}

data "aws_iam_policy_document" "collector_permissions" {
  statement {
    sid     = "WriteOnlyRawAndGtfsArchive"
    effect  = "Allow"
    actions = ["s3:PutObject"]
    resources = [
      "${local.archive_bucket_arn}/raw/*",
      "${local.archive_bucket_arn}/gtfs/*",
    ]
  }

  statement {
    sid       = "EmitCollectorHeartbeatMetrics"
    effect    = "Allow"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]

    condition {
      test     = "StringEquals"
      variable = "cloudwatch:namespace"
      values   = [var.cloudwatch_namespace]
    }
  }
}

resource "aws_iam_role_policy" "collector_inline" {
  name   = "${local.name_prefix}-write-only"
  role   = aws_iam_role.collector.id
  policy = data.aws_iam_policy_document.collector_permissions.json
}

resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.collector.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_instance_profile" "collector" {
  name = "${local.name_prefix}-profile"
  role = aws_iam_role.collector.name
}

# --- Security Group: zero inbound rules, outbound only ---

resource "aws_security_group" "collector" {
  name        = "${local.name_prefix}-sg"
  description = "Transit Grade collector: zero inbound ports (SSM only), outbound internet access."
  vpc_id      = data.aws_vpc.default.id
}

resource "aws_vpc_security_group_egress_rule" "all_outbound_ipv4" {
  security_group_id = aws_security_group.collector.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

# --- EC2 Instance: ARM64 t4g.nano, IMDSv2 required, encrypted gp3 EBS ---

resource "aws_instance" "collector" {
  ami                         = data.aws_ssm_parameter.al2023_arm64.value
  instance_type               = var.instance_type
  subnet_id                   = sort(data.aws_subnets.default.ids)[0]
  vpc_security_group_ids      = [aws_security_group.collector.id]
  iam_instance_profile        = aws_iam_instance_profile.collector.name
  associate_public_ip_address = true
  user_data_replace_on_change = true

  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 2 # Needed so the Docker bridge container can reach IMDSv2.
  }

  root_block_device {
    volume_type           = "gp3"
    volume_size           = var.root_volume_size_gb
    encrypted             = true
    delete_on_termination = true
  }

  user_data = templatefile("${path.module}/user_data.sh.tftpl", {
    environment          = var.environment
    archive_bucket_name  = var.archive_bucket_name
    aws_region           = var.aws_region
    collector_image      = var.collector_image
    cloudwatch_namespace = var.cloudwatch_namespace
    collector_user_agent = var.collector_user_agent
  })

  tags = {
    Name = local.name_prefix
  }
}

# --- Monitoring: SNS email alert + CloudWatch Alarm on missing upload heartbeats ---

resource "aws_sns_topic" "alerts" {
  name = "${local.name_prefix}-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

resource "aws_cloudwatch_metric_alarm" "uploads_stopped" {
  alarm_name          = "${local.name_prefix}-uploads-stopped"
  alarm_description   = "Triggers if Transit Grade (${var.environment}) stops uploading 5-minute bundles to S3."
  namespace           = var.cloudwatch_namespace
  metric_name         = "BundleUploaded"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = var.alarm_missing_periods
  datapoints_to_alarm = var.alarm_missing_periods
  threshold           = 1
  comparison_operator = "LessThanThreshold"
  treat_missing_data  = "breaching"

  dimensions = {
    Environment = var.environment
  }

  alarm_actions = [aws_sns_topic.alerts.arn]
  ok_actions    = [aws_sns_topic.alerts.arn]
}
