# EventBridge Scheduler starts the tasks (ADR-0031). Created DISABLED until the images exist and a manual run passed.
# The kill switch disables them; `terraform apply` with schedules_enabled = true turns them back on.

locals {
  network = {
    subnets          = data.aws_subnets.default.ids
    security_groups  = [aws_security_group.tasks.id]
    assign_public_ip = true
  }
}

resource "aws_scheduler_schedule" "raw" {
  name                         = "gh-events-raw-hourly"
  schedule_expression          = "cron(7 * * * ? *)"
  schedule_expression_timezone = "UTC"
  state                        = var.schedules_enabled ? "ENABLED" : "DISABLED"
  lifecycle {
    # ADR-0038: on/off belongs to operations. The kill switch disables schedules outside Terraform, and a CI apply
    # must not silently re-enable them. Resume deliberately: scripts/resume_schedules.py.
    ignore_changes = [state]
  }
  flexible_time_window {
    mode = "OFF"
  }
  target {
    arn      = aws_ecs_cluster.main.arn
    role_arn = aws_iam_role.scheduler.arn
    ecs_parameters {
      task_definition_arn = aws_ecs_task_definition.raw.arn_without_revision # always the latest revision
      launch_type         = "FARGATE"
      network_configuration {
        subnets          = local.network.subnets
        security_groups  = local.network.security_groups
        assign_public_ip = local.network.assign_public_ip
      }
    }
    retry_policy {
      maximum_event_age_in_seconds = 900 # a start that can't happen within 15 min is left to the next hour
      maximum_retry_attempts       = 3
    }
  }
}

resource "aws_scheduler_schedule" "lake" {
  name                         = "gh-events-lake-daily"
  schedule_expression          = "cron(30 2 * * ? *)"
  schedule_expression_timezone = "UTC"
  state                        = var.schedules_enabled ? "ENABLED" : "DISABLED"
  lifecycle {
    # ADR-0038: on/off belongs to operations. The kill switch disables schedules outside Terraform, and a CI apply
    # must not silently re-enable them. Resume deliberately: scripts/resume_schedules.py.
    ignore_changes = [state]
  }
  flexible_time_window {
    mode = "OFF"
  }
  target {
    arn      = aws_ecs_cluster.main.arn
    role_arn = aws_iam_role.scheduler.arn
    ecs_parameters {
      task_definition_arn = aws_ecs_task_definition.lake.arn_without_revision
      capacity_provider_strategy {
        capacity_provider = "FARGATE_SPOT" # ADR-0031: interruptions only delay an idempotent run
        weight            = 1
      }
      network_configuration {
        subnets          = local.network.subnets
        security_groups  = local.network.security_groups
        assign_public_ip = local.network.assign_public_ip
      }
    }
    retry_policy {
      maximum_event_age_in_seconds = 3600 # no Spot capacity for an hour → tomorrow's run catches up
      maximum_retry_attempts       = 10
    }
  }
}
