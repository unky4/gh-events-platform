output "data_bucket" {
  value = aws_s3_bucket.data.id
}

output "data_bucket_arn" {
  value = aws_s3_bucket.data.arn
}

output "warehouse" {
  description = "Iceberg warehouse root for the Glue catalog."
  value       = local.warehouse
}

output "glue_databases" {
  value = [for d in aws_glue_catalog_database.lake : d.name]
}
