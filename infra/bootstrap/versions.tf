# Bootstrap stack (ADR-0034): the remote-state bucket and the cost guardrails that must exist before anything else
# (ADR-0033). Its own state stays local (git-ignored): it holds no secrets, and losing it means importing a few
# resources, not losing data.
terraform {
  required_version = "~> 1.17"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = {
      project = "gh-events"
      stack   = "bootstrap"
      managed = "terraform"
    }
  }
}
