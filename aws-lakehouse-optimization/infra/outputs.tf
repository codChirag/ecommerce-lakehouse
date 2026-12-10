output "raw_bucket_name" {
  value = aws_s3_bucket.data["raw"].bucket
}

output "curated_bucket_name" {
  value = aws_s3_bucket.data["curated"].bucket
}

output "analytics_bucket_name" {
  value = aws_s3_bucket.data["analytics"].bucket
}

output "glue_database_name" {
  value = aws_glue_catalog_database.lakehouse.name
}

output "glue_workflow_name" {
  value = aws_glue_workflow.lakehouse.name
}

output "glue_role_arn" {
  value = aws_iam_role.glue.arn
}

output "athena_workgroup_name" {
  value = aws_athena_workgroup.lakehouse.name
}
