variable "region" {
  description = "The project's Region. The new AWS account type assigns it from the contact address (ADR-0030)."
  type        = string
  default     = "eu-west-2"
}

variable "alert_email" {
  description = "Where budget alerts go. Personal: set it in terraform.tfvars (git-ignored), never in code."
  type        = string
}

variable "monthly_budget_usd" {
  description = "The hard ceiling from requirements.md."
  type        = number
  default     = 10
}

variable "kill_switch_usd" {
  description = "Actual cost (before credits) at which the kill switch fires. Below the ceiling because cost data lags (ADR-0033)."
  type        = number
  default     = 7
}

variable "github_repo" {
  description = "owner/name of the repo whose main branch may deploy the platform stack (ADR-0038)."
  type        = string
  default     = "unky4/gh-events-platform"
}

variable "github_subject_repo" {
  description = <<-EOT
    The repo as GitHub writes it in the OIDC `sub` claim. This repo uses immutable subjects (owner@id/repo@id), so a
    deleted and re-created repo with the same name can never match. See
    `gh api repos/<owner>/<repo>/actions/oidc/customization/sub` (sub_claim_prefix).
  EOT
  type        = string
  default     = "unky4@10577751/gh-events-platform@1504049542"
}
