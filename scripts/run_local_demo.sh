#!/bin/bash
# ==============================================================================
# LOCAL DEMO & REPRODUCIBILITY TEST SCRIPT (No AWS Account Required)
# ==============================================================================
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

SAMPLE_CSV="sample_data/events_sample.csv"
OUT_DIR="local_output/processed"
METRICS_JSON="local_output/etl_summary.json"

PYTHON_BIN="python3"
if [ -x "$PROJECT_ROOT/.venv/bin/python" ]; then
    PYTHON_BIN="$PROJECT_ROOT/.venv/bin/python"
fi

if ! command -v java >/dev/null 2>&1 && [ -d "$HOME/.local/jdk-17" ]; then
    export JAVA_HOME="$HOME/.local/jdk-17"
    export PATH="$JAVA_HOME/bin:$PATH"
fi

echo "[1/3] Generating reproducible sample CSV (5,000 rows, seed=42)..."
"$PYTHON_BIN" scripts/generate_sample_data.py --output "$SAMPLE_CSV" --rows 5000 --seed 42

if ! "$PYTHON_BIN" -c "import pyspark" 2>/dev/null; then
    echo "ERROR: PySpark is not installed in $PYTHON_BIN."
    echo "Install with: $PYTHON_BIN -m pip install pyspark"
    exit 1
fi

echo "[2/3] Running PySpark ETL job in LOCAL_MODE..."
rm -rf "$OUT_DIR" "$METRICS_JSON"
"$PYTHON_BIN" spark/etl_job.py \
    --LOCAL_MODE true \
    --JOB_NAME "ecom-local-demo" \
    --RAW_S3_PATH "$SAMPLE_CSV" \
    --PROCESSED_S3_PATH "$OUT_DIR" \
    --METRICS_S3_PATH "$METRICS_JSON" \
    --DEMO_MODE false

echo "[3/3] Verifying Parquet output & data quality assertions..."
"$PYTHON_BIN" - <<'PY'
import json
from pyspark.sql import SparkSession

with open("local_output/etl_summary.json", encoding="utf-8") as f:
    metrics = json.load(f)

assert metrics["status"] == "SUCCEEDED"
assert metrics["input_records_processed"] == 5000
assert metrics["valid_processed_records"] < 5000
assert metrics["dropped_anomalies_and_duplicates_count"] > 0

spark = SparkSession.builder.appName("verify-local-parquet").master("local[*]").getOrCreate()
df = spark.read.parquet("local_output/processed")
assert df.filter("price <= 0 OR price IS NULL").count() == 0, "Found invalid price!"
assert df.filter("category_code IS NULL OR brand IS NULL").count() == 0, "Found null category/brand!"
print(f"LOCAL VERIFICATION PASSED: {df.count()} clean Parquet records verified.")
spark.stop()
PY
