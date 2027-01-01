output "state_bucket" {
  description = "Backend bucket for the data and platform stacks."
  value       = aws_s3_bucket.state.id
}

output "cost_alerts_topic_arn" {
  description = "The kill-switch Lambda (platform) subscribes here."
  value       = aws_sns_topic.cost_alerts.arn
}

output "ci_deploy_role_arn" {
  description = "Set as the GitHub Actions variable AWS_DEPLOY_ROLE_ARN (ADR-0038)."
  value       = aws_iam_role.deploy.arn
}
