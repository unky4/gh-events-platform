# Job failures (ADR-0031): any task that stops with a non-zero exit code, fails to start, or loses its Spot capacity.
resource "aws_sns_topic" "job_alerts" {
  name = "gh-events-job-alerts"
}

resource "aws_sns_topic_subscription" "job_alerts_email" {
  topic_arn = aws_sns_topic.job_alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

resource "aws_sns_topic_policy" "job_alerts" {
  arn = aws_sns_topic.job_alerts.arn
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "events.amazonaws.com" }
      Action    = "SNS:Publish"
      Resource  = aws_sns_topic.job_alerts.arn
      Condition = { ArnEquals = { "aws:SourceArn" = aws_cloudwatch_event_rule.task_failed.arn } }
    }]
  })
}

resource "aws_cloudwatch_event_rule" "task_failed" {
  name = "gh-events-task-failed"
  event_pattern = jsonencode({
    source        = ["aws.ecs"]
    "detail-type" = ["ECS Task State Change"]
    detail = {
      clusterArn = [aws_ecs_cluster.main.arn]
      lastStatus = ["STOPPED"]
      "$or" = [
        { containers = { exitCode = [{ "anything-but" = 0 }] } },
        { stopCode = ["TaskFailedToStart", "SpotInterruption"] },
      ]
    }
  })
}

resource "aws_cloudwatch_event_target" "task_failed" {
  rule = aws_cloudwatch_event_rule.task_failed.name
  arn  = aws_sns_topic.job_alerts.arn
  input_transformer {
    input_paths = {
      group    = "$.detail.group"
      stopCode = "$.detail.stopCode"
      reason   = "$.detail.stoppedReason"
      exitCode = "$.detail.containers[0].exitCode"
    }
    input_template = "\"gh-events task failed: <group> (exit <exitCode>, <stopCode>): <reason>\""
  }
}
