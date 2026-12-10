data "aws_caller_identity" "current" {}

locals {
  buckets = {
    raw       = var.raw_bucket_name
    curated   = var.curated_bucket_name
    analytics = var.analytics_bucket_name
  }
  tags = {
    Project   = var.project_name
    ManagedBy = "terraform"
    Layer     = "data-lakehouse"
  }
}

resource "aws_s3_bucket" "data" {
  for_each = local.buckets
  bucket   = each.value
  tags     = merge(local.tags, { Zone = each.key })
}

resource "aws_s3_bucket_public_access_block" "data" {
  for_each                = aws_s3_bucket.data
  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data" {
  for_each = aws_s3_bucket.data
  bucket   = each.value.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_versioning" "data" {
  for_each = aws_s3_bucket.data
  bucket   = each.value.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_object" "glue_script" {
  bucket = aws_s3_bucket.data["raw"].id
  key    = "glue/job.py"
  source = "${path.module}/../glue/job.py"
  etag   = filemd5("${path.module}/../glue/job.py")
}

resource "aws_glue_catalog_database" "lakehouse" {
  name = var.glue_database_name
}

resource "aws_iam_role" "glue" {
  name = "${var.project_name}-glue-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
      Action = "sts:AssumeRole"
    }]
  })
  tags = local.tags
}

resource "aws_iam_role_policy" "glue" {
  name = "${var.project_name}-data-access"
  role = aws_iam_role.glue.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = ["s3:ListBucket"]
        Resource = [for bucket in aws_s3_bucket.data : bucket.arn]
      },
      {
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = [for bucket in aws_s3_bucket.data : "${bucket.arn}/*"]
      },
      {
        Effect = "Allow"
        Action = [
          "glue:GetDatabase", "glue:GetTable", "glue:CreateTable", "glue:UpdateTable",
          "glue:GetJob", "glue:StartJobRun", "glue:GetJobRun", "glue:GetWorkflowRun"
        ]
        Resource = "*"
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "arn:aws:logs:${var.aws_region}:${data.aws_caller_identity.current.account_id}:*"
      }
    ]
  })
}

resource "aws_glue_job" "stage" {
  for_each = {
    etl     = { stage = "etl",     timeout = 60 }
    quality = { stage = "quality", timeout = 30 }
  }

  name     = "${var.project_name}-${each.key}"
  role_arn = aws_iam_role.glue.arn
  glue_version       = "4.0"
  worker_type        = "G.1X"
  number_of_workers  = 2
  max_retries        = 0
  timeout            = each.value.timeout

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.data["raw"].bucket}/${aws_s3_object.glue_script.key}"
    python_version  = "3"
  }

  execution_property {
    max_concurrent_runs = 1
  }

  default_arguments = {
    "--job-language"                         = "python"
    "--datalake-formats"                     = "delta"
    "--enable-glue-datacatalog"              = "true"
    "--enable-metrics"                       = "true"
    "--enable-continuous-cloudwatch-log"     = "true"
    "--job-bookmark-option"                  = "job-bookmark-enable"
    "--RAW_BUCKET"                           = aws_s3_bucket.data["raw"].bucket
    "--CURATED_BUCKET"                       = aws_s3_bucket.data["curated"].bucket
    "--ANALYTICS_BUCKET"                     = aws_s3_bucket.data["analytics"].bucket
    "--STAGE"                                = each.value.stage
  }
  tags = local.tags
}

resource "aws_glue_workflow" "lakehouse" {
  name = "${var.project_name}-workflow"
}

resource "aws_glue_trigger" "etl_schedule" {
  name              = "${var.project_name}-daily"
  type              = "SCHEDULED"
  schedule          = var.glue_schedule
  workflow_name     = aws_glue_workflow.lakehouse.name
  start_on_creation = true

  actions {
    job_name = aws_glue_job.stage["etl"].name
  }
}

resource "aws_glue_trigger" "quality_after_etl" {
  name              = "${var.project_name}-quality-after-etl"
  type              = "CONDITIONAL"
  workflow_name     = aws_glue_workflow.lakehouse.name
  start_on_creation = true

  predicate {
    conditions {
      job_name = aws_glue_job.stage["etl"].name
      state    = "SUCCEEDED"
    }
  }

  actions {
    job_name = aws_glue_job.stage["quality"].name
  }
}

resource "aws_athena_workgroup" "lakehouse" {
  name = var.athena_workgroup_name
  configuration {
    enforce_workgroup_configuration = true
    result_configuration {
      output_location = "s3://${aws_s3_bucket.data["analytics"].bucket}/athena-results/"
    }
  }
  tags = local.tags
}

resource "aws_glue_catalog_table" "daily_sales" {
  name          = "daily_sales"
  database_name = aws_glue_catalog_database.lakehouse.name
  table_type    = "EXTERNAL_TABLE"
  parameters = {
    classification = "parquet"
    typeOfData     = "file"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.data["analytics"].bucket}/daily_sales/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
      parameters = { "serialization.format" = "1" }
    }
    columns {
      name = "city"
      type = "string"
    }
    columns {
      name = "order_count"
      type = "bigint"
    }
    columns {
      name = "gross_sales"
      type = "double"
    }
    columns {
      name = "average_order_value"
      type = "double"
    }
  }
  partition_keys {
    name = "event_date"
    type = "date"
  }
}
