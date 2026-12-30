variable "region" {
  type    = string
  default = "eu-west-2"
}

variable "glue_databases" {
  description = "Iceberg namespaces used by the code (bronze, silver, dq) and dbt (gold). Tables are created by the code, not here."
  type        = list(string)
  default     = ["bronze", "silver", "gold", "dq"]
}

variable "raw_to_glacier_ir_days" {
  description = "Raw moves to Glacier Instant Retrieval after this many days (ADR-0033)."
  type        = number
  default     = 30
}

variable "noncurrent_version_days" {
  description = "Overwritten or deleted objects stay recoverable this long (ADR-0032)."
  type        = number
  default     = 14
}
