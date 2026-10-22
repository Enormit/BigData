import sys
import time
import json
from datetime import datetime

from pyspark.context import SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_timestamp, year, month, dayofmonth, hour,
    date_format, split, when, trim, lower, size, lpad, round as spark_round
)
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, DoubleType
)

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

def main():
    # 1. Resolve Required & Optional Job Arguments
    # Mandatory arguments
    mandatory_args = getResolvedOptions(sys.argv, [
        'JOB_NAME',
        'RAW_S3_PATH',
        'PROCESSED_S3_PATH'
    ])

    job_name = mandatory_args['JOB_NAME']
    raw_s3_path = mandatory_args['RAW_S3_PATH']
    processed_s3_path = mandatory_args['PROCESSED_S3_PATH']

    # Optional demo arguments with safe defaults
    demo_mode_str = "true"
    demo_limit_int = 500000
    if '--DEMO_MODE' in sys.argv:
        demo_mode_str = getResolvedOptions(sys.argv, ['DEMO_MODE'])['DEMO_MODE']
    if '--DEMO_RECORD_LIMIT' in sys.argv:
        try:
            demo_limit_int = int(getResolvedOptions(sys.argv, ['DEMO_RECORD_LIMIT'])['DEMO_RECORD_LIMIT'])
        except Exception:
            demo_limit_int = 500000

    is_demo_mode = (demo_mode_str.lower() == "true")

    # 2. Initialize Spark & Glue Contexts
    sc = SparkContext()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    job = Job(glueContext)
    job.init(job_name, mandatory_args)

    # Enable Spark Adaptive Query Execution for distributed optimization
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.parquet.compression.codec", "snappy")

    start_epoch = time.time()
    start_iso = datetime.utcnow().isoformat() + "Z"

    print("================================================================================")
    print(f"AWS GLUE DISTRIBUTED PYSPARK ETL JOB STARTED: {job_name}")
    print(f"Input Raw S3 Path:      {raw_s3_path}")
    print(f"Output Processed Path:  {processed_s3_path}")
    print(f"Execution Mode:         {'DEMO SUBSET (FAST & CHEAP)' if is_demo_mode else 'FULL BIG DATA (100%)'}")
    if is_demo_mode:
        print(f"Demo Record Limit:      {demo_limit_int:,} records")
    print(f"Start Timestamp:        {start_iso}")
    print("================================================================================")

    # 3. Explicit Schema Definition for High Performance CSV Parsing
    raw_schema = StructType([
        StructField("event_time", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", LongType(), True),
        StructField("category_id", LongType(), True),
        StructField("category_code", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("user_id", LongType(), True),
        StructField("user_session", StringType(), True)
    ])

    # 4. Ingest Raw Dataset from S3 Raw Bucket (Full dataset loaded by EC2)
    print("[ETL STEP 1/5] Ingesting full raw CSV dataset from S3 Raw Bucket...")
    raw_df = spark.read \
        .option("header", "true") \
        .option("mode", "PERMISSIVE") \
        .schema(raw_schema) \
        .csv(raw_s3_path)

    total_raw_count = raw_df.count()
    print(f"--> Total Raw Records stored in S3 Raw (Uploaded by EC2): {total_raw_count:,}")

    # Subsetting for demo if demo mode is active
    if is_demo_mode:
        print(f"--> [DEMO MODE] Selecting top {demo_limit_int:,} records for fast demo processing...")
        processing_df = raw_df.limit(demo_limit_int)
        input_records_count = processing_df.count()
    else:
        print("--> [FULL MODE] Processing 100% of all ingested raw records...")
        processing_df = raw_df
        input_records_count = total_raw_count

    print(f"--> Records entering ETL pipeline: {input_records_count:,}")

    # 5. Data Cleansing & Veracity Verification
    print("[ETL STEP 2/5] Performing data cleansing and anomaly filtering (Veracity)...")
    
    # Filter 1: Valid essential keys (event_time, user_id, product_id must be non-null)
    # Filter 2: Price must be non-null and positive (> 0.0)
    valid_records_filter = (
        col("event_time").isNotNull() &
        col("user_id").isNotNull() &
        col("product_id").isNotNull() &
        col("price").isNotNull() &
        (col("price") > 0.0)
    )

    valid_filtered_df = processing_df.filter(valid_records_filter)

    # 6. Normalization, Imputation & Feature Enrichment
    print("[ETL STEP 3/5] Normalizing missing categories/brands and engineering temporal features...")
    
    # Impute missing category_code and brand
    normalized_df = valid_filtered_df.withColumn(
        "category_code",
        when(col("category_code").isNull() | (trim(col("category_code")) == ""), "unknown.category")
        .otherwise(lower(trim(col("category_code"))))
    ).withColumn(
        "brand",
        when(col("brand").isNull() | (trim(col("brand")) == ""), "generic")
        .otherwise(lower(trim(col("brand"))))
    )

    # Parse timestamp and derive analytical partition attributes
    enriched_df = normalized_df.withColumn(
        "event_timestamp",
        to_timestamp(col("event_time"), "yyyy-MM-dd HH:mm:ss 'UTC'")
    ).withColumn(
        "year",
        year(col("event_timestamp"))
    ).withColumn(
        "month",
        lpad(month(col("event_timestamp")), 2, "0")
    ).withColumn(
        "day",
        lpad(dayofmonth(col("event_timestamp")), 2, "0")
    ).withColumn(
        "hour",
        hour(col("event_timestamp"))
    ).withColumn(
        "day_of_week",
        date_format(col("event_timestamp"), "E")
    ).withColumn(
        "main_category",
        split(col("category_code"), "\\.")[0]
    ).withColumn(
        "sub_category",
        when(size(split(col("category_code"), "\\.")) > 1, split(col("category_code"), "\\.")[1])
        .otherwise("none")
    ).withColumn(
        "price_tier",
        when(col("price") < 50.0, "budget")
        .when(col("price") <= 300.0, "mid_range")
        .otherwise("premium")
    )

    # Filter out rows where timestamp parsing failed
    final_df = enriched_df.filter(col("event_timestamp").isNotNull())

    # 7. Quality Metrics Calculation
    print("[ETL STEP 4/5] Computing Data Quality & Processing Metrics...")
    final_processed_count = final_df.count()
    dropped_anomalies_count = input_records_count - final_processed_count
    data_retention_rate = (final_processed_count / input_records_count * 100.0) if input_records_count > 0 else 0.0

    # 8. Optimized Distributed Output Write (Columnar Parquet + Snappy + Partitioning)
    print(f"[ETL STEP 5/5] Writing {final_processed_count:,} records to Parquet with partitions (year, month, event_type)...")
    final_df.write \
        .mode("overwrite") \
        .partitionBy("year", "month", "event_type") \
        .parquet(processed_s3_path)

    end_epoch = time.time()
    elapsed_seconds = max(1.0, end_epoch - start_epoch)
    throughput = input_records_count / elapsed_seconds

    # 9. Format Structured Evidence JSON for CloudWatch Logs & Reports
    summary_metrics = {
        "job_name": job_name,
        "status": "SUCCEEDED",
        "mode": "DEMO_SUBSET" if is_demo_mode else "FULL_DATASET",
        "ec2_total_raw_records_in_s3": total_raw_count,
        "input_records_processed": input_records_count,
        "valid_processed_records": final_processed_count,
        "dropped_anomalies_count": dropped_anomalies_count,
        "data_retention_percentage": round(data_retention_rate, 2),
        "elapsed_seconds": round(elapsed_seconds, 2),
        "throughput_records_per_sec": round(throughput, 2),
        "output_format": "Parquet (Snappy)",
        "partitions": ["year", "month", "event_type"]
    }

    print("================================================================================")
    print("ETL JOB EXECUTION SUMMARY METRICS (FOR CLOUDWATCH & REPORTING)")
    print("================================================================================")
    print(json.dumps(summary_metrics, indent=2))
    print("================================================================================")

    job.commit()
    print("AWS Glue Job committed successfully.")

if __name__ == '__main__':
    main()
