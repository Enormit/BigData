# 1. Athena Workgroup
resource "aws_athena_workgroup" "analytics_wg" {
  name          = "${var.project_name}_${var.environment}_wg"
  description   = "Athena workgroup for eCommerce Big Data Analytics"
  state         = "ENABLED"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true

    result_configuration {
      output_location = "s3://${aws_s3_bucket.artifacts.id}/athena-results/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }

  tags = {
    Name = "${var.project_name}-athena-workgroup"
  }
}

# 2. Pre-configured Named Queries in Athena Console


# Query 1: Sync Partition Metadata
resource "aws_athena_named_query" "sync_partitions" {
  name      = "01_Sync_Partitions"
  workgroup = aws_athena_workgroup.analytics_wg.id
  database  = aws_glue_catalog_database.ecom_db.name
  query     = "MSCK REPAIR TABLE ${aws_glue_catalog_database.ecom_db.name}.events;"
}

# Query 2B: Data Quality & Schema Sample Check (AFTER)
resource "aws_athena_named_query" "sample_records" {
  name      = "02B_Sample_Records_AFTER_Processed"
  workgroup = aws_athena_workgroup.analytics_wg.id
  database  = aws_glue_catalog_database.ecom_db.name
  query     = <<EOF
SELECT
  event_timestamp,
  event_type,
  product_id,
  brand,
  main_category,
  price,
  price_tier,
  user_id,
  year,
  month
FROM ${aws_glue_catalog_database.ecom_db.name}.events
LIMIT 20;
EOF
}

# Query 4B: Conversion Funnel Analysis (AFTER)
resource "aws_athena_named_query" "funnel_analysis" {
  name      = "04B_Conversion_Funnel_AFTER_Processed"
  workgroup = aws_athena_workgroup.analytics_wg.id
  database  = aws_glue_catalog_database.ecom_db.name
  query     = <<EOF
SELECT
  event_type,
  COUNT(*) AS total_events,
  COUNT(DISTINCT user_id) AS unique_users,
  COUNT(DISTINCT user_session) AS unique_sessions
FROM ${aws_glue_catalog_database.ecom_db.name}.events
GROUP BY event_type
ORDER BY total_events DESC;
EOF
}

# Query 5B: Top 10 High-Revenue Brands (AFTER)
resource "aws_athena_named_query" "top_brands" {
  name      = "05B_Top_Revenue_Brands_AFTER_Processed"
  workgroup = aws_athena_workgroup.analytics_wg.id
  database  = aws_glue_catalog_database.ecom_db.name
  query     = <<EOF
SELECT
  brand,
  COUNT(*) AS total_purchases,
  ROUND(SUM(price), 2) AS total_revenue_usd,
  ROUND(AVG(price), 2) AS avg_item_price_usd
FROM ${aws_glue_catalog_database.ecom_db.name}.events
WHERE event_type = 'purchase' AND brand != 'generic'
GROUP BY brand
ORDER BY total_revenue_usd DESC
LIMIT 10;
EOF
}

# Query 6: Hourly Traffic & Purchasing Heatmap
resource "aws_athena_named_query" "hourly_traffic" {
  name      = "06_Hourly_Traffic_Heatmap"
  workgroup = aws_athena_workgroup.analytics_wg.id
  database  = aws_glue_catalog_database.ecom_db.name
  query     = <<EOF
SELECT
  hour,
  COUNT(*) AS total_actions,
  SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS purchase_count,
  ROUND(SUM(CASE WHEN event_type = 'purchase' THEN price ELSE 0.0 END), 2) AS hourly_revenue
FROM ${aws_glue_catalog_database.ecom_db.name}.events
GROUP BY hour
ORDER BY hour ASC;
EOF
}

# Query 2A: Raw CSV Sample Records (BEFORE)
resource "aws_athena_named_query" "raw_sample_records" {
  name      = "02A_Sample_Records_BEFORE_Raw"
  workgroup = aws_athena_workgroup.analytics_wg.id
  database  = aws_glue_catalog_database.ecom_db.name
  query     = <<EOF
SELECT
  event_time,
  event_type,
  product_id,
  category_id,
  category_code,
  brand,
  price,
  user_id,
  user_session
FROM ${aws_glue_catalog_database.ecom_db.name}.raw_events
LIMIT 20;
EOF
}

# Query 3A: Raw CSV Data Quality Audit (BEFORE)
resource "aws_athena_named_query" "raw_data_quality_audit" {
  name      = "03A_Data_Quality_Audit_BEFORE_Raw"
  workgroup = aws_athena_workgroup.analytics_wg.id
  database  = aws_glue_catalog_database.ecom_db.name
  query     = <<EOF
SELECT
  COUNT(*) AS total_records,
  SUM(CASE WHEN NULLIF(TRIM(category_code), '') IS NULL THEN 1 ELSE 0 END) AS null_category_count,
  SUM(CASE WHEN NULLIF(TRIM(brand), '') IS NULL THEN 1 ELSE 0 END) AS null_brand_count,
  SUM(CASE WHEN TRY_CAST(price AS DOUBLE) IS NULL OR TRY_CAST(price AS DOUBLE) <= 0 THEN 1 ELSE 0 END) AS invalid_price_count,
  SUM(CASE WHEN NULLIF(TRIM(user_id), '') IS NULL OR NULLIF(TRIM(product_id), '') IS NULL THEN 1 ELSE 0 END) AS missing_key_count
FROM ${aws_glue_catalog_database.ecom_db.name}.raw_events;
EOF
}

# Query 3B: Processed Parquet Data Quality Audit (AFTER)
resource "aws_athena_named_query" "processed_data_quality_audit" {
  name      = "03B_Data_Quality_Audit_AFTER_Processed"
  workgroup = aws_athena_workgroup.analytics_wg.id
  database  = aws_glue_catalog_database.ecom_db.name
  query     = <<EOF
SELECT
  COUNT(*) AS total_records,
  SUM(CASE WHEN category_code IS NULL OR category_code = '' THEN 1 ELSE 0 END) AS null_category_count,
  SUM(CASE WHEN brand IS NULL OR brand = '' THEN 1 ELSE 0 END) AS null_brand_count,
  SUM(CASE WHEN price IS NULL OR price <= 0 THEN 1 ELSE 0 END) AS invalid_price_count,
  SUM(CASE WHEN user_id IS NULL OR product_id IS NULL THEN 1 ELSE 0 END) AS missing_key_count
FROM ${aws_glue_catalog_database.ecom_db.name}.events;
EOF
}

# Query 4A: Raw CSV Conversion Funnel (BEFORE)
resource "aws_athena_named_query" "raw_funnel_analysis" {
  name      = "04A_Conversion_Funnel_BEFORE_Raw"
  workgroup = aws_athena_workgroup.analytics_wg.id
  database  = aws_glue_catalog_database.ecom_db.name
  query     = <<EOF
SELECT
  event_type,
  COUNT(*) AS total_events,
  COUNT(DISTINCT user_id) AS unique_users,
  ROUND(SUM(TRY_CAST(price AS DOUBLE)), 2) AS total_amount_usd
FROM ${aws_glue_catalog_database.ecom_db.name}.raw_events
GROUP BY event_type
ORDER BY total_events DESC;
EOF
}

# Query 5A: Raw CSV Top 10 Revenue Brands (BEFORE)
resource "aws_athena_named_query" "raw_top_brands" {
  name      = "05A_Top_Revenue_Brands_BEFORE_Raw"
  workgroup = aws_athena_workgroup.analytics_wg.id
  database  = aws_glue_catalog_database.ecom_db.name
  query     = <<EOF
SELECT
  LOWER(TRIM(brand)) AS brand,
  COUNT(*) AS total_purchases,
  ROUND(SUM(TRY_CAST(price AS DOUBLE)), 2) AS total_revenue_usd,
  ROUND(AVG(TRY_CAST(price AS DOUBLE)), 2) AS avg_price_usd
FROM ${aws_glue_catalog_database.ecom_db.name}.raw_events
WHERE event_type = 'purchase'
  AND event_time LIKE '2019-10%'
  AND NULLIF(TRIM(brand), '') IS NOT NULL
  AND TRY_CAST(price AS DOUBLE) > 0
GROUP BY LOWER(TRIM(brand))
ORDER BY total_revenue_usd DESC
LIMIT 10;
EOF
}
