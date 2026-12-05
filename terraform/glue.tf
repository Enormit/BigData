# 1. AWS Glue Data Catalog Database
resource "aws_glue_catalog_database" "ecom_db" {
  name        = "${replace(var.project_name, "-", "_")}_${var.environment}_db"
  description = "Glue Data Catalog database for eCommerce Data Lake"
}

# 2. AWS Glue Distributed PySpark ETL Job
resource "aws_glue_job" "ecom_etl_job" {
  name              = "${var.project_name}-${var.environment}-etl-job"
  role_arn          = aws_iam_role.glue_service_role.arn
  glue_version      = var.glue_version
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers
  timeout           = var.glue_job_timeout
  max_retries       = 0

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.artifacts.id}/${aws_s3_object.glue_etl_script.key}"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-spark-ui"                  = "true"
    "--spark-event-logs-path"            = "s3://${aws_s3_bucket.artifacts.id}/spark-ui-logs/"
    "--TempDir"                          = "s3://${aws_s3_bucket.artifacts.id}/temporary/"
    "--RAW_S3_PATH"                      = "s3://${aws_s3_bucket.raw.id}/${var.raw_data_prefix}"
    "--PROCESSED_S3_PATH"                = "s3://${aws_s3_bucket.processed.id}/${var.processed_data_prefix}"
    "--METRICS_S3_PATH"                  = "s3://${aws_s3_bucket.artifacts.id}/metrics/etl_summary.json"
    "--enable-glue-datacatalog"          = "true"
    "--DEMO_MODE"                        = var.glue_demo_mode ? "true" : "false"
    "--DEMO_RECORD_LIMIT"                = tostring(var.glue_demo_limit)
  }

  tags = {
    Name = "${var.project_name}-glue-etl-job"
    Role = "DistributedProcessing"
  }

  depends_on = [
    aws_s3_object.glue_etl_script,
    aws_iam_role_policy_attachment.glue_service_attachment,
    aws_iam_role_policy_attachment.glue_s3_policy_attachment
  ]
}

# 3. AWS Glue Catalog Table (External Table for Amazon Athena queries)
resource "aws_glue_catalog_table" "events_table" {
  name          = "events"
  database_name = aws_glue_catalog_database.ecom_db.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    "classification"      = "parquet"
    "typeOfData"          = "file"
    "EXTERNAL"            = "TRUE"
    "parquet.compression" = "SNAPPY"
  }

  # Partition Keys
  partition_keys {
    name = "year"
    type = "string"
  }
  partition_keys {
    name = "month"
    type = "string"
  }
  partition_keys {
    name = "event_type"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.processed.id}/${var.processed_data_prefix}"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      name                  = "ParquetHiveSerDe"
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
      parameters = {
        "serialization.format" = "1"
      }
    }

    # Data Columns
    columns {
      name = "event_time"
      type = "string"
    }
    columns {
      name = "event_timestamp"
      type = "timestamp"
    }
    columns {
      name = "product_id"
      type = "bigint"
    }
    columns {
      name = "category_id"
      type = "bigint"
    }
    columns {
      name = "category_code"
      type = "string"
    }
    columns {
      name = "main_category"
      type = "string"
    }
    columns {
      name = "sub_category"
      type = "string"
    }
    columns {
      name = "brand"
      type = "string"
    }
    columns {
      name = "price"
      type = "double"
    }
    columns {
      name = "price_tier"
      type = "string"
    }
    columns {
      name = "user_id"
      type = "bigint"
    }
    columns {
      name = "user_session"
      type = "string"
    }
    columns {
      name = "day"
      type = "string"
    }
    columns {
      name = "hour"
      type = "int"
    }
    columns {
      name = "day_of_week"
      type = "string"
    }
  }

  depends_on = [aws_glue_catalog_database.ecom_db]
}

# 4. AWS Glue Catalog Table for Raw CSV (Before ETL comparison in Athena)
resource "aws_glue_catalog_table" "raw_events_table" {
  name          = "raw_events"
  database_name = aws_glue_catalog_database.ecom_db.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    "classification"         = "csv"
    "typeOfData"             = "file"
    "EXTERNAL"               = "TRUE"
    "skip.header.line.count" = "1"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.raw.id}/${var.raw_data_prefix}"
    input_format  = "org.apache.hadoop.mapred.TextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"

    ser_de_info {
      name                  = "LazySimpleSerDe"
      serialization_library = "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"
      parameters = {
        "field.delim"          = ","
        "serialization.format" = ","
      }
    }

    columns {
      name = "event_time"
      type = "string"
    }
    columns {
      name = "event_type"
      type = "string"
    }
    columns {
      name = "product_id"
      type = "string"
    }
    columns {
      name = "category_id"
      type = "string"
    }
    columns {
      name = "category_code"
      type = "string"
    }
    columns {
      name = "brand"
      type = "string"
    }
    columns {
      name = "price"
      type = "string"
    }
    columns {
      name = "user_id"
      type = "string"
    }
    columns {
      name = "user_session"
      type = "string"
    }
  }

  depends_on = [aws_glue_catalog_database.ecom_db]
}
