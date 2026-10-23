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

# Query 2: Data Quality & Schema Sample Check
resource "aws_athena_named_query" "sample_records" {
  name      = "02_Sample_Cleaned_Records"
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

# Query 3: Conversion Funnel Analysis (View -> Cart -> Purchase)
resource "aws_athena_named_query" "funnel_analysis" {
  name      = "03_Conversion_Funnel_Analysis"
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

# Query 4: Top 10 High-Revenue Brands
resource "aws_athena_named_query" "top_brands" {
  name      = "04_Top_Revenue_Brands"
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

# Query 5: Hourly Traffic & Purchasing Heatmap
resource "aws_athena_named_query" "hourly_traffic" {
  name      = "05_Hourly_Traffic_Heatmap"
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
