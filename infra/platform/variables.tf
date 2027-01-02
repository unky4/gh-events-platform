variable "region" {
  type    = string
  default = "eu-west-2"
}

variable "state_bucket" {
  description = "The bootstrap stack's state_bucket output (to read the data stack's outputs)."
  type        = string
}

variable "alert_email" {
  description = "Where job-failure alerts go. Personal: terraform.tfvars locally, the ALERT_EMAIL secret in CI."
  type        = string
  sensitive   = true # CI logs are public (ADR-0038)
}

variable "schedules_enabled" {
  description = "State at creation only: afterwards Terraform ignores it (ADR-0038). Resume after the kill switch with scripts/resume_schedules.py."
  type        = bool
  default     = false
}

variable "raw_image" {
  description = "Slim ingest image pinned by commit (ADR-0031, ADR-0038): ghcr.io/unky4/gh-events-raw:<sha>. CI passes the merged SHA."
  type        = string
}

variable "lake_image" {
  description = "Spark + dbt image pinned by commit (ADR-0031, ADR-0038): ghcr.io/unky4/gh-events-lake:<sha>. CI passes the merged SHA."
  type        = string
}

variable "cloud_since" {
  description = "First hour of the cloud window (one healthy month + live, ADR-0001). The ingest refuses anything earlier."
  type        = string
  default     = "2026-12-01T00"
}

# Timeouts (ADR-0031): shorter than each schedule's interval, so runs never overlap. The sweeper stops anything older.
variable "raw_timeout_minutes" {
  type    = number
  default = 15
}

variable "lake_timeout_minutes" {
  type    = number
  default = 90
}

variable "log_flood_bytes_per_hour" {
  description = "CloudWatch Logs has no ingestion cap: above this in one hour, the alarm fires the kill switch (ADR-0033). Normal runs log kilobytes."
  type        = number
  default     = 50000000
}

variable "github_subject_repo" {
  description = "The repo as GitHub writes it in the OIDC `sub` claim (immutable owner@id/repo@id form; see bootstrap)."
  type        = string
  default     = "unky4@10577751/gh-events-platform@1504049542"
}
