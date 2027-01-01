data "aws_caller_identity" "current" {}

data "terraform_remote_state" "data" {
  backend = "s3"
  config = {
    bucket = var.state_bucket
    key    = "data/terraform.tfstate"
    region = var.region
  }
}

# The bootstrap stack keeps local state, so it is found by name instead of through remote state.
data "aws_sns_topic" "cost_alerts" {
  name = "gh-events-cost-alerts"
}

data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
  filter {
    name   = "default-for-az"
    values = ["true"]
  }
}

data "aws_route_tables" "default" {
  vpc_id = data.aws_vpc.default.id
}

locals {
  account    = data.aws_caller_identity.current.account_id
  bucket     = data.terraform_remote_state.data.outputs.data_bucket
  bucket_arn = data.terraform_remote_state.data.outputs.data_bucket_arn
  root       = "s3://${local.bucket}"
  glue_dbs   = data.terraform_remote_state.data.outputs.glue_databases
  cluster    = "gh-events"
  schedules  = ["gh-events-raw-hourly", "gh-events-lake-daily"]
  common_env = [
    { name = "GH_EVENTS_ROOT", value = local.root },
    { name = "AWS_REGION", value = var.region },
    { name = "GH_EVENTS_SINCE", value = var.cloud_since },
  ]
}
