resource "aws_ecs_cluster" "main" {
  name = local.cluster
  setting {
    name  = "containerInsights"
    value = "disabled" # paid metrics; failures are caught by the task-state rule instead
  }
}

resource "aws_ecs_cluster_capacity_providers" "main" {
  cluster_name       = aws_ecs_cluster.main.name
  capacity_providers = ["FARGATE", "FARGATE_SPOT"]
}

resource "aws_cloudwatch_log_group" "raw" {
  name              = "/gh-events/raw-hourly"
  retention_in_days = 14
}

resource "aws_cloudwatch_log_group" "lake" {
  name              = "/gh-events/lake-daily"
  retention_in_days = 14
}

# raw-hourly: the existing state-driven live ingest (it plans every hour that isn't terminal, so a missed run is
# caught up by the next one). The in-container `timeout` is ADR-0031's job timeout.
resource "aws_ecs_task_definition" "raw" {
  lifecycle {
    # A new image means a new revision (task definitions are immutable): register it before the old one is
    # deregistered, so a schedule firing mid-deploy always finds an active revision (ADR-0038).
    create_before_destroy = true
  }
  family                   = "gh-events-raw-hourly"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 256
  memory                   = 512
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.ingest.arn
  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64"
  }
  container_definitions = jsonencode([{
    name        = "raw"
    image       = var.raw_image
    essential   = true
    command     = ["timeout", "--kill-after=60s", "${var.raw_timeout_minutes}m", "gh-ingest", "live"]
    environment = local.common_env
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.raw.name
        awslogs-region        = var.region
        awslogs-stream-prefix = "raw"
      }
    }
  }])
}

# lake-daily: bronze → silver → gold (changed days) → DQ → serving export, one entrypoint (ADR-0031).
resource "aws_ecs_task_definition" "lake" {
  lifecycle {
    # A new image means a new revision (task definitions are immutable): register it before the old one is
    # deregistered, so a schedule firing mid-deploy always finds an active revision (ADR-0038).
    create_before_destroy = true
  }
  family                   = "gh-events-lake-daily"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 4096
  memory                   = 8192
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.transform.arn
  ephemeral_storage {
    size_in_gib = 30 # Spark shuffle and spill for one day
  }
  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64"
  }
  container_definitions = jsonencode([{
    name      = "lake"
    image     = var.lake_image
    essential = true
    command   = ["timeout", "--kill-after=60s", "${var.lake_timeout_minutes}m", "gh-cloud-daily"]
    environment = concat(local.common_env, [
      { name = "GH_CATALOG_TYPE", value = "glue" },
      { name = "GH_DBT_WAREHOUSE", value = "${local.root}/lakehouse/warehouse" },
    ])
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.lake.name
        awslogs-region        = var.region
        awslogs-stream-prefix = "lake"
      }
    }
  }])
}
