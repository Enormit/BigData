#!/bin/bash
# ==============================================================================
# SCRIPT 03: THU THẬP MINH CHỨNG VÀ ĐO LƯỜNG HIỆU NĂNG TỰ ĐỘNG
# ==============================================================================
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
TF_DIR="$PROJECT_ROOT/terraform"

cd "$TF_DIR"
RAW_BUCKET=$(terraform output -raw s3_raw_bucket 2>/dev/null || echo "")
PROCESSED_BUCKET=$(terraform output -raw s3_processed_bucket 2>/dev/null || echo "")
ARTIFACTS_BUCKET=$(terraform output -raw s3_artifacts_bucket 2>/dev/null || echo "")
GLUE_JOB_NAME=$(terraform output -raw glue_job_name 2>/dev/null || echo "")
GLUE_DB=$(terraform output -raw glue_database_name 2>/dev/null || echo "ecom_bigdata_dev_db")
ATHENA_WG=$(terraform output -raw athena_workgroup 2>/dev/null || echo "primary")
ATHENA_OUT=$(terraform output -raw athena_query_results_s3_path 2>/dev/null || echo "")

EVIDENCE_DIR="$PROJECT_ROOT/evidence"
mkdir -p "$EVIDENCE_DIR"

if [ -z "$RAW_BUCKET" ] || [ -z "$PROCESSED_BUCKET" ]; then
    echo "LỖI: Chưa có thông tin S3 Buckets từ Terraform."
    exit 1
fi

echo "================================================================================"
echo "BÁO CÁO THỐNG KÊ LƯU TRỮ VÀ CHẤT LƯỢNG DỮ LIỆU (STORAGE & PROCESSING)"
echo "================================================================================"

# 1. Tính toán dung lượng S3 Raw
echo "Đang tính dung lượng S3 Raw Bucket..."
RAW_SIZE_BYTES=$(aws s3 ls "s3://$RAW_BUCKET/input/" --recursive --summarize | grep "Total Size" | awk '{print $3}' || echo "0")
if [ -z "$RAW_SIZE_BYTES" ] || [ "$RAW_SIZE_BYTES" = "0" ]; then
    RAW_SIZE_BYTES=1
fi
RAW_SIZE_MB=$(awk "BEGIN {printf \"%.2f\", $RAW_SIZE_BYTES / 1024 / 1024}")

# 2. Tính toán dung lượng S3 Processed Parquet
echo "Đang tính dung lượng S3 Processed Parquet Bucket..."
PROC_SIZE_BYTES=$(aws s3 ls "s3://$PROCESSED_BUCKET/events/" --recursive --summarize | grep "Total Size" | awk '{print $3}' || echo "0")
if [ -z "$PROC_SIZE_BYTES" ] || [ "$PROC_SIZE_BYTES" = "0" ]; then
    PROC_SIZE_BYTES=1
fi
PROC_SIZE_MB=$(awk "BEGIN {printf \"%.2f\", $PROC_SIZE_BYTES / 1024 / 1024}")

# 3. Tính tỷ lệ tối ưu lưu trữ (Compression Ratio)
REDUCTION_RATIO=$(awk "BEGIN {printf \"%.2f\", (1 - ($PROC_SIZE_BYTES / $RAW_SIZE_BYTES)) * 100}")

echo "--------------------------------------------------------------------------------"
echo "KẾT QUẢ TỐI ƯU HÓA LƯU TRỮ (STORAGE OPTIMIZATION):"
echo " - Dung lượng thô (Raw CSV):               $RAW_SIZE_MB MB"
echo " - Dung lượng sau xử lý (Parquet Snappy):  $PROC_SIZE_MB MB"
echo " - Tỷ lệ tiết kiệm không gian đĩa:         $REDUCTION_RATIO %"
echo "--------------------------------------------------------------------------------"

# 4. Trích xuất Metrics từ Glue Job Run gần nhất
echo "Đang lấy thông số thực thi từ Glue Job..."
LATEST_RUN_ID=$(aws glue get-job-runs --job-name "$GLUE_JOB_NAME" --max-results 1 --query "JobRuns[0].Id" --output text 2>/dev/null || echo "")

if [ -n "$LATEST_RUN_ID" ] && [ "$LATEST_RUN_ID" != "None" ]; then
    RUN_INFO=$(aws glue get-job-run --job-name "$GLUE_JOB_NAME" --run-id "$LATEST_RUN_ID" --query "JobRun" --output json)
    EXEC_TIME=$(echo "$RUN_INFO" | grep '"ExecutionTime"' | head -1 | awk -F': ' '{print $2}' | tr -d ',')
    DPU_HOURS=$(echo "$RUN_INFO" | grep '"AllocatedCapacity"' | head -1 | awk -F': ' '{print $2}' | tr -d ',')
    echo " - Job Run ID:                             $LATEST_RUN_ID"
    echo " - Tổng thời gian chạy (Execution Time):   $EXEC_TIME giây"
    echo " - Số Worker phân tán cấp phát:           2 Workers G.1X ($DPU_HOURS DPU)"
fi

# 5. Tải etl_summary.json từ S3 Artifacts
if [ -n "$ARTIFACTS_BUCKET" ]; then
    echo "Đang tải etl_summary.json từ s3://$ARTIFACTS_BUCKET/metrics/etl_summary.json..."
    if aws s3 cp "s3://$ARTIFACTS_BUCKET/metrics/etl_summary.json" "$EVIDENCE_DIR/etl_summary.json" 2>/dev/null; then
        echo " -> Đã lưu vào $EVIDENCE_DIR/etl_summary.json"
        cat "$EVIDENCE_DIR/etl_summary.json"
    else
        echo " -> Chưa tìm thấy metrics JSON trên S3 (hãy chạy Glue Job trước)."
    fi
fi

# 6. Chạy Athena Queries tự động và lưu kết quả minh chứng
run_athena_query() {
    local label="$1"
    local sql="$2"
    local out_file="$3"

    local qid
    qid=$(aws athena start-query-execution \
        --query-string "$sql" \
        --query-execution-context "Database=$GLUE_DB" \
        --work-group "$ATHENA_WG" \
        --result-configuration "OutputLocation=$ATHENA_OUT" \
        --query "QueryExecutionId" --output text)

    local state="RUNNING"
    while [ "$state" = "RUNNING" ] || [ "$state" = "QUEUED" ]; do
        sleep 2
        state=$(aws athena get-query-execution --query-execution-id "$qid" --query "QueryExecution.Status.State" --output text)
    done

    echo " -> Athena [$label]: $state (QueryExecutionId: $qid)"
    if [ "$state" = "SUCCEEDED" ]; then
        aws athena get-query-execution --query-execution-id "$qid" \
            --query "QueryExecution.Statistics" --output json > "$EVIDENCE_DIR/${out_file}_stats.json"
        if [ -n "$out_file" ] && [ "$out_file" != "repair" ]; then
            aws athena get-query-results --query-execution-id "$qid" --output json > "$EVIDENCE_DIR/${out_file}_results.json"
        fi
    fi
}

if [ -n "$ATHENA_OUT" ]; then
    echo "--------------------------------------------------------------------------------"
    echo "ĐANG CHẠY TRUY VẤN KIỂM CHỨNG TRÊN AMAZON ATHENA..."
    run_athena_query "MSCK REPAIR" "MSCK REPAIR TABLE ${GLUE_DB}.events;" "repair"
    run_athena_query "Conversion Funnel" "SELECT event_type, COUNT(*) AS total_events, COUNT(DISTINCT user_id) AS unique_active_users FROM ${GLUE_DB}.events GROUP BY event_type ORDER BY total_events DESC;" "funnel"
    run_athena_query "Top 10 Brands" "SELECT brand, COUNT(*) AS total_orders, ROUND(SUM(price), 2) AS total_revenue_usd FROM ${GLUE_DB}.events WHERE event_type = 'purchase' AND brand != 'generic' GROUP BY brand ORDER BY total_revenue_usd DESC LIMIT 10;" "top_brands"
fi

echo "================================================================================"
echo "MINH CHỨNG ĐÃ ĐƯỢC LƯU TẠI $EVIDENCE_DIR/"
echo "================================================================================"
