variable "aws_region" {
  description = "AWS region for the lakehouse resources."
  type        = string
  default     = "ap-south-1"
}

variable "raw_bucket_name" {
  description = "Globally unique S3 bucket for immutable raw events."
  type        = string
}

variable "curated_bucket_name" {
  description = "Globally unique S3 bucket for curated Delta data."
  type        = string
}

variable "analytics_bucket_name" {
  description = "Globally unique S3 bucket for analytics Parquet data and Athena results."
  type        = string
}

variable "project_name" {
  description = "Lowercase prefix for Glue and Athena resources."
  type        = string
  default     = "aws-lakehouse-optimization"
}

variable "glue_database_name" {
  description = "Glue Data Catalog database used by Athena."
  type        = string
  default     = "aws_lakehouse_optimization"
}

variable "athena_workgroup_name" {
  description = "Athena workgroup name."
  type        = string
  default     = "aws-lakehouse-optimization"
}

variable "glue_schedule" {
  description = "Glue workflow schedule in AWS cron syntax."
  type        = string
  default     = "cron(0 2 * * ? *)"
}
