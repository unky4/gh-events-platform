# gh-dashboard: the dashboard build reads the serving tables (ADR-0040). GitHub Actions on main assumes it through the
# OIDC provider that bootstrap created (ADR-0038). Read-only, serving/ only: it can't see raw, the lake or the manifests.

# The provider's ARN is built, not looked up: the CI deploy role may not even read the provider (its NoSelfEscalation
# deny, ADR-0038), and the first deploy of this file failed on exactly that data source.
locals {
  github_oidc_provider_arn = "arn:aws:iam::${local.account}:oidc-provider/token.actions.githubusercontent.com"
}

data "aws_iam_policy_document" "dashboard_trust" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [local.github_oidc_provider_arn]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }
    # main only (pushes, schedules and manual runs on main all carry this subject). The job that assumes the role
    # must not use a GitHub environment: that changes the subject to ...:environment:<name>.
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values   = ["repo:${var.github_subject_repo}:ref:refs/heads/main"]
    }
  }
}

resource "aws_iam_role" "dashboard" {
  name                 = "gh-dashboard"
  description          = "GitHub Actions on main: read the serving tables to build the dashboard (ADR-0040)"
  assume_role_policy   = data.aws_iam_policy_document.dashboard_trust.json
  max_session_duration = 3600
}

data "aws_iam_policy_document" "dashboard" {
  statement {
    sid       = "ReadServing"
    actions   = ["s3:GetObject"]
    resources = ["${local.bucket_arn}/serving/*"]
  }
  statement {
    sid       = "ListServing" # to find the Parquet files of the run a LATEST pointer names
    actions   = ["s3:ListBucket"]
    resources = [local.bucket_arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["serving/*"]
    }
  }
}

resource "aws_iam_role_policy" "dashboard" {
  name   = "read-serving"
  role   = aws_iam_role.dashboard.id
  policy = data.aws_iam_policy_document.dashboard.json
}
