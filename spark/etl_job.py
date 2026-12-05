import sys
import os
import time
import json
import argparse
from datetime import datetime, timezone

from pyspark.context import SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_timestamp, year, month, dayofmonth, hour,
    date_format, split, when, trim, lower, size, lpad
)
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, DoubleType
)

try:
    from awsglue.utils import getResolvedOptions
    from awsglue.context import GlueContext
    from awsglue.job import Job
    HAS_AWS_GLUE = True
except ImportError:
    HAS_AWS_GLUE = False


def parse_job_arguments():
    """Parse mandatory and optional arguments for both AWS Glue and local Spark."""
    parser = argparse.ArgumentParser(description="PySpark eCommerce ETL Job")
    parser.add_argument("--JOB_NAME", default="ecom-local-etl-job")
    parser.add_argument("--RAW_S3_PATH", required=True)
    parser.add_argument("--PROCESSED_S3_PATH", required=True)
    parser.add_argument("--DEMO_MODE", default="true")
    parser.add_argument("--DEMO_RECORD_LIMIT", default="500000")
    parser.add_argument("--METRICS_S3_PATH", default="")
    parser.add_argument("--LOCAL_MODE", default="false")

    args, _ = parser.parse_known_args()
    is_local = args.LOCAL_MODE.lower() == "true" or not HAS_AWS_GLUE

    if not is_local:
        mandatory = getResolvedOptions(sys.argv, [
            "JOB_NAME",
            "RAW_S3_PATH",
            "PROCESSED_S3_PATH"
        ])
        args.JOB_NAME = mandatory["JOB_NAME"]
        args.RAW_S3_PATH = mandatory["RAW_S3_PATH"]
        args.PROCESSED_S3_PATH = mandatory["PROCESSED_S3_PATH"]
        for opt in ["DEMO_MODE", "DEMO_RECORD_LIMIT", "METRICS_S3_PATH"]:
            if f"--{opt}" in sys.argv:
                setattr(args, opt, getResolvedOptions(sys.argv, [opt])[opt])

    try:
        demo_limit_int = int(args.DEMO_RECORD_LIMIT)
    except (TypeError, ValueError):
        demo_limit_int = 500000

    return {
        "job_name": args.JOB_NAME,
        "raw_s3_path": args.RAW_S3_PATH,
        "processed_s3_path": args.PROCESSED_S3_PATH,
        "is_demo_mode": args.DEMO_MODE.lower() == "true",
        "demo_limit_int": demo_limit_int,
        "metrics_path": args.METRICS_S3_PATH.strip(),
        "is_local": is_local,
    }


def write_metrics_output(metrics: dict, metrics_path: str) -> None:
    """Persist ETL summary metrics JSON to S3 or local filesystem."""
    if not metrics_path:
        return

    payload = json.dumps(metrics, indent=2)
    if metrics_path.startswith("s3://"):
        import boto3
        without_scheme = metrics_path[5:]
        bucket, _, key = without_scheme.partition("/")
        if bucket and key:
            boto3.client("s3").put_object(
                Bucket=bucket,
                Key=key,
                Body=payload.encode("utf-8"),
                ContentType="application/json"
            )
            print(f"--> Metrics JSON uploaded to {metrics_path}")
    else:
        parent_dir = os.path.dirname(metrics_path)
        if parent_dir:
            os.makedirs(parent_dir, exist_ok=True)
        with open(metrics_path, "w", encoding="utf-8") as f:
            f.write(payload + "\n")
        print(f"--> Metrics JSON written to {metrics_path}")


def main():
    # 1. Resolve Required & Optional Job Arguments
    cfg = parse_job_arguments()
    job_name = cfg["job_name"]
    raw_s3_path = cfg["raw_s3_path"]
    processed_s3_path = cfg["processed_s3_path"]
    is_demo_mode = cfg["is_demo_mode"]
    demo_limit_int = cfg["demo_limit_int"]
    metrics_path = cfg["metrics_path"]
    is_local = cfg["is_local"]

    # 2. Initialize Spark & Glue Contexts
    job = None
    if is_local:
        spark = (
            SparkSession.builder
            .appName(job_name)
            .master("local[*]")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.parquet.compression.codec", "snappy")
            .config("spark.sql.ansi.enabled", "false")
            .getOrCreate()
        )
    else:
        sc = SparkContext()
        glueContext = GlueContext(sc)
        spark = glueContext.spark_session
        job = Job(glueContext)
        job.init(job_name, {
            "JOB_NAME": job_name,
            "RAW_S3_PATH": raw_s3_path,
            "PROCESSED_S3_PATH": processed_s3_path,
        })
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.parquet.compression.codec", "snappy")
        spark.conf.set("spark.sql.ansi.enabled", "false")

    start_epoch = time.time()
    start_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    print("================================================================================")
    print(f"DISTRIBUTED PYSPARK ETL JOB STARTED: {job_name}")
    print(f"Runtime Environment:    {'LOCAL SPARK' if is_local else 'AWS GLUE'}")
    print(f"Input Raw Path:         {raw_s3_path}")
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
    print("[EVIDENCE - BEFORE] Sample raw records (top 5):")
    processing_df.show(5, truncate=False)

    # 5. Data Cleansing & Veracity Verification
    print("[ETL STEP 2/5] Performing data cleansing, anomaly filtering, and deduplication (Veracity)...")

    # Filter 1: Valid essential keys (event_time, event_type, user_id, product_id must be non-null)
    # Filter 2: Price must be non-null and positive (> 0.0)
    valid_records_filter = (
        col("event_time").isNotNull() &
        col("event_type").isNotNull() &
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

    # Filter out rows where timestamp parsing failed and deduplicate events
    dedup_keys = ["event_time", "event_type", "product_id", "user_id", "user_session"]
    final_df = (
        enriched_df
        .filter(col("event_timestamp").isNotNull())
        .dropDuplicates(dedup_keys)
        .cache()
    )

    try:
        # 7. Quality Metrics Calculation
        print("[ETL STEP 4/5] Computing Data Quality & Processing Metrics...")
        final_processed_count = final_df.count()
        dropped_anomalies_count = input_records_count - final_processed_count
        data_retention_rate = (final_processed_count / input_records_count * 100.0) if input_records_count > 0 else 0.0

        print("[EVIDENCE - AFTER] Sample cleaned & enriched records (top 5):")
        final_df.show(5, truncate=False)

        # 8. Optimized Distributed Output Write (Columnar Parquet + Snappy + Partitioning)
        print(f"[ETL STEP 5/5] Writing {final_processed_count:,} records to Parquet with partitions (year, month, event_type)...")
        final_df.write \
            .mode("overwrite") \
            .partitionBy("year", "month", "event_type") \
            .parquet(processed_s3_path)
    finally:
        final_df.unpersist()

    end_epoch = time.time()
    elapsed_seconds = max(1.0, end_epoch - start_epoch)
    throughput = input_records_count / elapsed_seconds

    # 9. Format Structured Evidence JSON for CloudWatch Logs, S3 & Reports
    summary_metrics = {
        "job_name": job_name,
        "status": "SUCCEEDED",
        "runtime": "LOCAL_SPARK" if is_local else "AWS_GLUE",
        "mode": "DEMO_SUBSET" if is_demo_mode else "FULL_DATASET",
        "ec2_total_raw_records_in_s3": total_raw_count,
        "input_records_processed": input_records_count,
        "valid_processed_records": final_processed_count,
        "dropped_anomalies_and_duplicates_count": dropped_anomalies_count,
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

    write_metrics_output(summary_metrics, metrics_path)

    if job is not None:
        job.commit()
        print("AWS Glue Job committed successfully.")
    else:
        spark.stop()
        print("Local Spark ETL Job completed successfully.")

if __name__ == '__main__':
    main()
