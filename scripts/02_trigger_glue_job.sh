#!/bin/bash
# ==============================================================================
# SCRIPT 02: KÍCH HOẠT VÀ THEO DÕI TIẾN ĐỘ AWS GLUE DISTRIBUTED JOB
# ==============================================================================
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
TF_DIR="$PROJECT_ROOT/terraform"

cd "$TF_DIR"
GLUE_JOB_NAME=$(terraform output -raw glue_job_name 2>/dev/null || echo "")
RAW_BUCKET=$(terraform output -raw s3_raw_bucket 2>/dev/null || echo "")

if [ -z "$GLUE_JOB_NAME" ] || [ -z "$RAW_BUCKET" ]; then
    echo "LỖI: Không tìm thấy Glue Job hoặc S3 Bucket từ Terraform output. Hãy chắc chắn đã chạy ./scripts/01_deploy_infra.sh!"
    exit 1
fi

echo "================================================================================"
echo "KIỂM TRA DỮ LIỆU ĐẦU VÀO TRÊN S3 RAW BUCKET"
echo "================================================================================"
echo "S3 Path: s3://$RAW_BUCKET/input/"
RAW_FILES=$(aws s3 ls "s3://$RAW_BUCKET/input/" || true)
echo "$RAW_FILES"

if [ -z "$RAW_FILES" ]; then
    echo "CẢNH BÁO: Chưa thấy file dữ liệu trong s3://$RAW_BUCKET/input/."
    echo "EC2 Ingestion Node có thể đang tải từ Kaggle. Bạn có muốn chờ thêm hoặc tiếp tục? (Ctrl+C để hủy)"
    sleep 5
fi

echo "================================================================================"
echo "KÍCH HOẠT AWS GLUE JOB: $GLUE_JOB_NAME"
echo "================================================================================"

RUN_ID=$(aws glue start-job-run --job-name "$GLUE_JOB_NAME" --query JobRunId --output text)
echo "Đã khởi chạy Job Run ID: $RUN_ID"
echo "Đang theo dõi trạng thái tiến độ thực thi..."

START_TIME=$(date +%s)
while true; do
    STATUS=$(aws glue get-job-run --job-name "$GLUE_JOB_NAME" --run-id "$RUN_ID" --query "JobRun.JobRunState" --output text)
    CURRENT_TIME=$(date +%s)
    ELAPSED=$((CURRENT_TIME - START_TIME))
    echo "[+$ELAPSED s] Trạng thái hiện tại: $STATUS"

    if [ "$STATUS" = "SUCCEEDED" ]; then
        echo "================================================================================"
        echo "AWS GLUE JOB ĐÃ HOÀN TẤT THÀNH CÔNG!"
        echo "Tổng thời gian thực thi: $ELAPSED giây"
        echo "================================================================================"
        break
    elif [ "$STATUS" = "FAILED" ] || [ "$STATUS" = "STOPPED" ] || [ "$STATUS" = "TIMEOUT" ]; then
        ERROR_MSG=$(aws glue get-job-run --job-name "$GLUE_JOB_NAME" --run-id "$RUN_ID" --query "JobRun.ErrorMessage" --output text)
        echo "LỖI: Glue Job kết thúc với trạng thái $STATUS!"
        echo "Chi tiết lỗi: $ERROR_MSG"
        exit 1
    fi
    sleep 15
done

echo "Tiếp theo: Chạy ./scripts/03_collect_metrics.sh để xem bảng minh chứng và số liệu!"
