data "aws_caller_identity" "current" {}

locals {
  bucket    = "gh-events-data-${data.aws_caller_identity.current.account_id}"
  warehouse = "s3://${local.bucket}/lakehouse/warehouse" # the code's layout: <root>/lakehouse/warehouse
}

# One bucket, four prefixes (ADR-0030): raw/, manifest/, lakehouse/ (warehouse + checkpoints), serving/. IAM scopes access per prefix (ADR-0032).
resource "aws_s3_bucket" "data" {
  bucket = local.bucket
  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_s3_bucket_versioning" "data" {
  bucket = aws_s3_bucket.data.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket                  = aws_s3_bucket.data.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "data" {
  bucket = aws_s3_bucket.data.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data" {
  bucket = aws_s3_bucket.data.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "data" {
  bucket = aws_s3_bucket.data.id

  rule {
    id     = "raw-to-glacier-ir"
    status = "Enabled"
    filter {
      prefix = "raw/"
    }
    transition {
      days          = var.raw_to_glacier_ir_days
      storage_class = "GLACIER_IR"
    }
  }

  rule {
    id     = "recoverable-for-a-while"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration {
      noncurrent_days = var.noncurrent_version_days
    }
    expiration {
      expired_object_delete_marker = true
    }
    abort_incomplete_multipart_upload {
      days_after_initiation = 1 # failed big uploads otherwise leave invisible, billed parts
    }
  }

  depends_on = [aws_s3_bucket_versioning.data]
}

resource "aws_s3_bucket_policy" "data" {
  bucket = aws_s3_bucket.data.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "DenyInsecureTransport"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:*"
        Resource  = [aws_s3_bucket.data.arn, "${aws_s3_bucket.data.arn}/*"]
        Condition = { Bool = { "aws:SecureTransport" = "false" } }
      },
      {
        # Raw is write-once (ADR-0002, ADR-0032): a PUT under raw/ must carry If-None-Match: *, so it fails if the
        # key exists. Applies to everyone, the admin included. The ingest code therefore uploads raw with a single
        # PutObject (hourly files are far below the 5 GB single-PUT limit), not a multipart upload.
        Sid       = "RawIsWriteOnce"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:PutObject"
        Resource  = "${aws_s3_bucket.data.arn}/raw/*"
        Condition = { Null = { "s3:if-none-match" = "true" } }
      },
    ]
  })
  depends_on = [aws_s3_bucket_public_access_block.data]
}

# The Iceberg catalog (ADR-0030). Terraform owns the databases; the pipeline and dbt own the tables in them.
resource "aws_glue_catalog_database" "lake" {
  for_each     = toset(var.glue_databases)
  name         = each.value
  location_uri = "${local.warehouse}/${each.value}.db"
  lifecycle {
    prevent_destroy = true
  }
}
