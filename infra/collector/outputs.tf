output "instance_id" {
  description = "EC2 instance ID (use with: aws ssm start-session --target <id>)."
  value       = aws_instance.collector.id
}

output "ssm_connect_command" {
  description = "Command to connect via AWS Systems Manager Session Manager (zero SSH ports)."
  value       = "aws ssm start-session --target ${aws_instance.collector.id} --region ${var.aws_region}"
}

output "iam_role_arn" {
  description = "ARN of the collector's write-only IAM role."
  value       = aws_iam_role.collector.arn
}

output "sns_topic_arn" {
  description = "SNS topic ARN for upload-stop alerts (remember to confirm the subscription email)."
  value       = aws_sns_topic.alerts.arn
}

output "alarm_name" {
  description = "CloudWatch alarm name monitoring 5-minute upload heartbeats."
  value       = aws_cloudwatch_metric_alarm.uploads_stopped.alarm_name
}
