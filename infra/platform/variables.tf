variable "region" {
  type    = string
  default = "eu-west-2"
}

variable "state_bucket" {
  description = "The bootstrap stack's state_bucket output (to read the data stack's outputs)."
  type        = string
}

variable "alert_email" {
  description = "Where job-failure alerts go. Personal: terraform.tfvars only (git-ignored)."
  type        = string
}

variable "schedules_enabled" {
  description = "Off until the images exist and the first manual run passed. The kill switch turns them off too; re-enable with apply."
  type        = bool
  default     = false
}

variable "raw_image" {
  description = "Slim ingest image (ADR-0031), public on GHCR."
  type        = string
  default     = "ghcr.io/unky4/gh-events-raw:latest"
}

variable "lake_image" {
  description = "Spark + dbt image (ADR-0031), public on GHCR."
  type        = string
  default     = "ghcr.io/unky4/gh-events-lake:latest"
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
