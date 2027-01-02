output "cluster" {
  value = aws_ecs_cluster.main.name
}

output "schedules_state" {
  value = { for s in [aws_scheduler_schedule.raw, aws_scheduler_schedule.lake] : s.name => s.state }
}

output "run_task_network" {
  description = "For a manual run: aws ecs run-task ... --network-configuration with these."
  value       = local.network
}

output "dashboard_role_arn" {
  description = "Set as the GitHub Actions variable AWS_DASHBOARD_ROLE_ARN (ADR-0040)."
  value       = aws_iam_role.dashboard.arn
}
