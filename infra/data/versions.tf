# Data stack (ADR-0034): the stateful layer. The data bucket and the Glue databases are protected with
# prevent_destroy; the platform stack can be destroyed and rebuilt without touching them.
terraform {
  required_version = "~> 1.17"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
  # Partial config: bucket and region come from backend.tfbackend (git-ignored; see the .example).
  #   terraform init -backend-config=backend.tfbackend
  backend "s3" {
    key          = "data/terraform.tfstate"
    use_lockfile = true # native S3 locking (Terraform >= 1.10), no DynamoDB table
    encrypt      = true
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = {
      project = "gh-events"
      stack   = "data"
      managed = "terraform"
    }
  }
}
