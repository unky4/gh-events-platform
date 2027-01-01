data "archive_file" "guard" {
  type        = "zip"
  source_file = "${path.module}/lambda/guard.py"
  output_path = "${path.module}/.build/guard.zip"
  # Same bytes on every machine: the laptop SSD reports 777, git and CI 644, and the mode is stored in the zip
  # (found when the first CI deploy re-uploaded unchanged code).
  output_file_mode = "0644"
}

resource "aws_cloudwatch_log_group" "guard" {
  name              = "/aws/lambda/gh-events-guard"
  retention_in_days = 14
}

resource "aws_lambda_function" "guard" {
  function_name    = "gh-events-guard"
  role             = aws_iam_role.guard.arn
  runtime          = "python3.13"
  handler          = "guard.handler"
  filename         = data.archive_file.guard.output_path
  source_code_hash = data.archive_file.guard.output_base64sha256
  timeout          = 60
  memory_size      = 128
  environment {
    variables = {
      SCHEDULES = join(",", local.schedules)
      CLUSTER   = local.cluster
      LIMITS_MINUTES = jsonencode({
        (aws_ecs_task_definition.raw.family)  = var.raw_timeout_minutes + 5
        (aws_ecs_task_definition.lake.family) = var.lake_timeout_minutes + 10
      })
    }
  }
  depends_on = [aws_cloudwatch_log_group.guard]
}

# Kill switch: the bootstrap's cost topic ($7 budget alert) → the guard.
resource "aws_sns_topic_subscription" "kill_switch" {
  topic_arn = data.aws_sns_topic.cost_alerts.arn
  protocol  = "lambda"
  endpoint  = aws_lambda_function.guard.arn
}

resource "aws_lambda_permission" "from_cost_topic" {
  statement_id  = "AllowCostTopic"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.guard.function_name
  principal     = "sns.amazonaws.com"
  source_arn    = data.aws_sns_topic.cost_alerts.arn
}

# Sweeper: every 15 minutes.
resource "aws_cloudwatch_event_rule" "sweeper" {
  name                = "gh-events-sweeper"
  schedule_expression = "rate(15 minutes)"
}

resource "aws_cloudwatch_event_target" "sweeper" {
  rule  = aws_cloudwatch_event_rule.sweeper.name
  arn   = aws_lambda_function.guard.arn
  input = jsonencode({ action = "sweep" })
}

resource "aws_lambda_permission" "from_sweeper_rule" {
  statement_id  = "AllowSweeperRule"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.guard.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.sweeper.arn
}

# Log flood (CloudWatch Logs has no ingestion cap): alarm → the cost topic → kill switch + email.
resource "aws_cloudwatch_metric_alarm" "log_flood" {
  alarm_name          = "gh-events-log-flood"
  alarm_description   = "Log ingestion above the hourly limit (ADR-0033): fires the kill switch."
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  threshold           = var.log_flood_bytes_per_hour
  treat_missing_data  = "notBreaching"
  alarm_actions       = [data.aws_sns_topic.cost_alerts.arn]

  metric_query {
    id          = "total"
    expression  = "raw + lake"
    label       = "IncomingBytes, both jobs"
    return_data = true
  }
  metric_query {
    id = "raw"
    metric {
      namespace   = "AWS/Logs"
      metric_name = "IncomingBytes"
      dimensions  = { LogGroupName = aws_cloudwatch_log_group.raw.name }
      period      = 3600
      stat        = "Sum"
    }
  }
  metric_query {
    id = "lake"
    metric {
      namespace   = "AWS/Logs"
      metric_name = "IncomingBytes"
      dimensions  = { LogGroupName = aws_cloudwatch_log_group.lake.name }
      period      = 3600
      stat        = "Sum"
    }
  }
}
