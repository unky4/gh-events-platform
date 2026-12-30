# One role per job, least privilege by action and S3 prefix (ADR-0032). No job role can delete raw.

data "aws_iam_policy_document" "ecs_tasks_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account]
    }
  }
}

# --- Task execution role: ECS itself uses it to pull the image and write logs (no data access) ---------------

resource "aws_iam_role" "task_execution" {
  name               = "gh-task-execution"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

resource "aws_iam_role_policy_attachment" "task_execution" {
  role       = aws_iam_role.task_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

# --- gh-ingest: raw-hourly ------------------------------------------------------------------------------------

resource "aws_iam_role" "ingest" {
  name               = "gh-ingest"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

data "aws_iam_policy_document" "ingest" {
  statement {
    sid       = "WriteOnceRaw" # no DeleteObject; the bucket policy also demands If-None-Match on every raw PUT
    actions   = ["s3:PutObject", "s3:GetObject"]
    resources = ["${local.bucket_arn}/raw/*"]
  }
  statement {
    sid       = "Manifest"
    actions   = ["s3:PutObject", "s3:GetObject"]
    resources = ["${local.bucket_arn}/manifest/*"]
  }
  statement {
    sid       = "ListOwnPrefixes"
    actions   = ["s3:ListBucket"]
    resources = [local.bucket_arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["raw/*", "manifest/*"]
    }
  }
}

resource "aws_iam_role_policy" "ingest" {
  name   = "gh-ingest"
  role   = aws_iam_role.ingest.id
  policy = data.aws_iam_policy_document.ingest.json
}

# --- gh-transform: lake-daily ---------------------------------------------------------------------------------

resource "aws_iam_role" "transform" {
  name               = "gh-transform"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

data "aws_iam_policy_document" "transform" {
  statement {
    sid       = "ReadRawAndManifest"
    actions   = ["s3:GetObject"]
    resources = ["${local.bucket_arn}/raw/*", "${local.bucket_arn}/manifest/*"]
  }
  statement {
    sid = "LakeAndServing" # delete: compaction, snapshot expiry, retention (ADR-0033); rebuildable from raw
    actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload",
    "s3:ListMultipartUploadParts"]
    resources = ["${local.bucket_arn}/lakehouse/*", "${local.bucket_arn}/serving/*"]
  }
  statement {
    sid       = "List"
    actions   = ["s3:ListBucket", "s3:ListBucketMultipartUploads", "s3:GetBucketLocation"]
    resources = [local.bucket_arn]
  }
  statement {
    sid = "GlueCatalogOurDatabases"
    actions = ["glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables", "glue:CreateTable",
    "glue:UpdateTable", "glue:DeleteTable"]
    resources = concat(
      ["arn:aws:glue:${var.region}:${local.account}:catalog"],
      [for d in local.glue_dbs : "arn:aws:glue:${var.region}:${local.account}:database/${d}"],
      [for d in local.glue_dbs : "arn:aws:glue:${var.region}:${local.account}:table/${d}/*"],
    )
  }
}

resource "aws_iam_role_policy" "transform" {
  name   = "gh-transform"
  role   = aws_iam_role.transform.id
  policy = data.aws_iam_policy_document.transform.json
}

# --- EventBridge Scheduler: may start our two task definitions and hand them their roles ----------------------

resource "aws_iam_role" "scheduler" {
  name = "gh-scheduler"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "scheduler.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = { StringEquals = { "aws:SourceAccount" = local.account } }
    }]
  })
}

data "aws_iam_policy_document" "scheduler" {
  statement {
    actions   = ["ecs:RunTask"]
    resources = ["${aws_ecs_task_definition.raw.arn_without_revision}:*", "${aws_ecs_task_definition.lake.arn_without_revision}:*"]
    condition {
      test     = "ArnEquals"
      variable = "ecs:cluster"
      values   = [aws_ecs_cluster.main.arn]
    }
  }
  statement {
    actions   = ["iam:PassRole"]
    resources = [aws_iam_role.task_execution.arn, aws_iam_role.ingest.arn, aws_iam_role.transform.arn]
    condition {
      test     = "StringEquals"
      variable = "iam:PassedToService"
      values   = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role_policy" "scheduler" {
  name   = "gh-scheduler"
  role   = aws_iam_role.scheduler.id
  policy = data.aws_iam_policy_document.scheduler.json
}

# --- gh-killswitch: the guard Lambda (kill switch + timeout sweeper); reads no data ---------------------------

resource "aws_iam_role" "guard" {
  name = "gh-killswitch"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

data "aws_iam_policy_document" "guard" {
  statement {
    sid       = "DisableOurSchedules"
    actions   = ["scheduler:GetSchedule", "scheduler:UpdateSchedule"]
    resources = [for s in local.schedules : "arn:aws:scheduler:${var.region}:${local.account}:schedule/default/${s}"]
  }
  statement {
    sid       = "UpdateScheduleRepassesItsRole"
    actions   = ["iam:PassRole"]
    resources = [aws_iam_role.scheduler.arn]
    condition {
      test     = "StringEquals"
      variable = "iam:PassedToService"
      values   = ["scheduler.amazonaws.com"]
    }
  }
  statement {
    sid       = "ListTasks"
    actions   = ["ecs:ListTasks"]
    resources = ["*"]
    condition {
      test     = "ArnEquals"
      variable = "ecs:cluster"
      values   = [aws_ecs_cluster.main.arn]
    }
  }
  statement {
    sid       = "StopOurTasks"
    actions   = ["ecs:DescribeTasks", "ecs:StopTask"]
    resources = ["arn:aws:ecs:${var.region}:${local.account}:task/${local.cluster}/*"]
  }
  statement {
    sid       = "OwnLogs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.guard.arn}:*"]
  }
}

resource "aws_iam_role_policy" "guard" {
  name   = "gh-killswitch"
  role   = aws_iam_role.guard.id
  policy = data.aws_iam_policy_document.guard.json
}
