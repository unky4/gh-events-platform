# CI deploys the platform stack through GitHub OIDC (ADR-0038). No AWS key exists anywhere: GitHub signs a token
# per workflow run, and STS swaps it for one-hour credentials of this role, but only for the main branch of this repo.
# Here in bootstrap because the role can't create itself: this stack is applied by hand, from a laptop, once.

locals {
  account     = data.aws_caller_identity.current.account_id
  deploy_role = "gh-events-ci-deploy"
  # Every role the platform stack manages is named gh-* (gh-ingest, gh-transform, ...).
  platform_roles = "arn:aws:iam::${local.account}:role/gh-*"
}

resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
  # No thumbprint: AWS validates GitHub's certificate itself (the provider's thumbprint_list is optional since v5.81).
}

data "aws_iam_policy_document" "deploy_trust" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.github.arn]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }
    # Exact match, no wildcard: a PR, a fork, another branch or another repo gets a different subject. Immutable form
    # (ids, not only names): found when the first CI deploy was refused with the name-only subject.
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values   = ["repo:${var.github_subject_repo}:ref:refs/heads/main"]
    }
  }
}

resource "aws_iam_role" "deploy" {
  name                 = local.deploy_role
  description          = "GitHub Actions on ${var.github_repo}@main: terraform apply of the platform stack (ADR-0038)"
  assume_role_policy   = data.aws_iam_policy_document.deploy_trust.json
  max_session_duration = 3600
}

# What `terraform plan/apply` of infra/platform touches, scoped by name wherever the service allows it.
data "aws_iam_policy_document" "deploy" {
  statement {
    sid       = "StateBucketList"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.state.arn]
  }
  statement {
    sid       = "PlatformStateReadWrite" # the state file and its lock file
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.state.arn}/platform/*"]
  }
  statement {
    sid       = "DataStateReadOnly" # terraform_remote_state: bucket name, Glue databases
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.state.arn}/data/*"]
  }
  statement {
    sid = "ReadOnlyDescribe" # these actions don't support resource-level permissions
    actions = [
      "ec2:Describe*", "ecs:Describe*", "ecs:List*", "logs:Describe*", "logs:ListTagsForResource",
      "scheduler:List*", "events:List*", "events:Describe*", "cloudwatch:Describe*", "cloudwatch:List*",
      "lambda:List*", "sns:List*", "iam:List*", "iam:Get*",
    ]
    resources = ["*"]
  }
  statement {
    sid       = "PlatformRoles"
    actions   = ["iam:*"]
    resources = [local.platform_roles]
  }
  statement {
    sid       = "EcsTaskDefinitions" # RegisterTaskDefinition has no resource-level permissions
    actions   = ["ecs:RegisterTaskDefinition", "ecs:DeregisterTaskDefinition", "ecs:TagResource", "ecs:UntagResource"]
    resources = ["*"]
  }
  statement {
    sid     = "EcsCluster"
    actions = ["ecs:*"]
    resources = [
      "arn:aws:ecs:${var.region}:${local.account}:cluster/gh-events",
      "arn:aws:ecs:${var.region}:${local.account}:task-definition/gh-events-*",
      "arn:aws:ecs:${var.region}:${local.account}:capacity-provider/*",
    ]
  }
  statement {
    sid       = "Schedules"
    actions   = ["scheduler:*"]
    resources = ["arn:aws:scheduler:${var.region}:${local.account}:schedule/default/gh-events-*"]
  }
  statement {
    sid       = "EventRules"
    actions   = ["events:*"]
    resources = ["arn:aws:events:${var.region}:${local.account}:rule/gh-events-*"]
  }
  statement {
    sid       = "GuardLambda"
    actions   = ["lambda:*"]
    resources = ["arn:aws:lambda:${var.region}:${local.account}:function:gh-events-guard"]
  }
  statement {
    sid     = "LogGroups"
    actions = ["logs:*"]
    resources = [
      "arn:aws:logs:${var.region}:${local.account}:log-group:/gh-events/*",
      "arn:aws:logs:${var.region}:${local.account}:log-group:/aws/lambda/gh-events-guard*",
    ]
  }
  statement {
    sid       = "Alarms"
    actions   = ["cloudwatch:*"]
    resources = ["arn:aws:cloudwatch:${var.region}:${local.account}:alarm:gh-events-*"]
  }
  statement {
    sid     = "Topics" # the job-alerts topic; the kill switch subscribes to bootstrap's cost topic
    actions = ["sns:*"]
    resources = [
      "arn:aws:sns:${var.region}:${local.account}:gh-events-job-alerts",
      aws_sns_topic.cost_alerts.arn,
    ]
  }
  statement {
    sid = "Network" # security group and S3 gateway endpoint in the default VPC; EC2 can't scope these by name
    actions = [
      "ec2:CreateSecurityGroup", "ec2:DeleteSecurityGroup", "ec2:AuthorizeSecurityGroup*",
      "ec2:RevokeSecurityGroup*", "ec2:UpdateSecurityGroupRuleDescriptions*", "ec2:CreateTags", "ec2:DeleteTags",
      "ec2:CreateVpcEndpoint", "ec2:ModifyVpcEndpoint", "ec2:DeleteVpcEndpoints",
    ]
    resources = ["*"]
  }

  # The role must never be able to widen its own rights, or the OIDC provider's trust.
  statement {
    sid       = "NoSelfEscalation"
    effect    = "Deny"
    actions   = ["iam:*"]
    resources = [aws_iam_role.deploy.arn, aws_iam_openid_connect_provider.github.arn]
  }
  # Bootstrap and data stay laptop-only (ADR-0038): no writes to their state, bucket, budget or cost topic policy.
  statement {
    sid       = "NoBootstrapOrDataState"
    effect    = "Deny"
    actions   = ["s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.state.arn}/data/*"]
  }
}

resource "aws_iam_role_policy" "deploy" {
  name   = "terraform-platform"
  role   = aws_iam_role.deploy.id
  policy = data.aws_iam_policy_document.deploy.json
}
