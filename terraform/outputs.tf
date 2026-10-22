output "aws_region" {
  description = "Deployed AWS Region"
  value       = var.aws_region
}

output "s3_raw_bucket" {
  description = "Name of the S3 Raw Bucket"
  value       = aws_s3_bucket.raw.id
}

output "s3_processed_bucket" {
  description = "Name of the S3 Processed Parquet Bucket"
  value       = aws_s3_bucket.processed.id
}

output "s3_artifacts_bucket" {
  description = "Name of the S3 Artifacts and Logs Bucket"
  value       = aws_s3_bucket.artifacts.id
}

output "ec2_ingestion_instance_id" {
  description = "Instance ID of the EC2 Ingestion Node"
  value       = var.enable_ec2_ingestion ? aws_instance.ingestion_node[0].id : "N/A (Disabled)"
}

output "ec2_ingestion_public_ip" {
  description = "Public IP of the EC2 Ingestion Node"
  value       = var.enable_ec2_ingestion ? aws_instance.ingestion_node[0].public_ip : "N/A (Disabled)"
}

output "glue_job_name" {
  description = "AWS Glue distributed ETL job name"
  value       = aws_glue_job.ecom_etl_job.name
}

output "glue_database_name" {
  description = "Glue Data Catalog database name"
  value       = aws_glue_catalog_database.ecom_db.name
}

output "glue_table_name" {
  description = "Glue Data Catalog external table name"
  value       = aws_glue_catalog_table.events_table.name
}

output "athena_workgroup" {
  description = "Athena Analytics Workgroup name"
  value       = aws_athena_workgroup.analytics_wg.name
}

output "athena_query_results_s3_path" {
  description = "S3 destination for Athena query results"
  value       = "s3://${aws_s3_bucket.artifacts.id}/athena-results/"
}
