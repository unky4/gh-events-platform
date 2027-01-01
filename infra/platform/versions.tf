# Platform stack (ADR-0034): everything stateless. `terraform destroy` + `apply` here must leave data and catalog
# untouched and the jobs working again (Module 7's done test).
terraform {
  required_version = "~> 1.17"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.7"
    }
  }
  # terraform init -backend-config=backend.tfbackend   (same file as the data stack's)
  backend "s3" {
    key          = "platform/terraform.tfstate"
    use_lockfile = true
    encrypt      = true
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = {
      project = "gh-events"
      stack   = "platform"
      managed = "terraform"
    }
  }
}
