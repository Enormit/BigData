#!/bin/bash
# Script chạy thủ công trên máy EC2 hoặc máy local để nạp dữ liệu vào S3
# Cách dùng: ./manual_ingest.sh <RAW_BUCKET_NAME> [DATASET_FILE]

set -e

RAW_BUCKET=$1
DATASET_FILE=${2:-"2019-Oct.csv"}

if [ -z "$RAW_BUCKET" ]; then
    echo "Usage: $0 <RAW_BUCKET_NAME> [DATASET_FILE]"
    echo "Example: $0 ecom-bigdata-dev-raw-abc123 2019-Oct.csv"
    exit 1
fi

echo "=== BẮT ĐẦU NẠP DỮ LIỆU THỦ CÔNG ==="
echo "Bucket đích: s3://$RAW_BUCKET/input/"
echo "Tệp dữ liệu: $DATASET_FILE"

if [ ! -f "$DATASET_FILE" ]; then
    echo "File $DATASET_FILE không tồn tại cục bộ. Đang tải từ Kaggle..."
    kaggle datasets download -d mkechinov/ecommerce-behavior-data-from-multi-category-store
    unzip -o ecommerce-behavior-data-from-multi-category-store.zip "$DATASET_FILE"
fi

echo "Đang upload lên S3..."
start_time=$(date +%s)
aws s3 cp "$DATASET_FILE" "s3://$RAW_BUCKET/input/$DATASET_FILE"
end_time=$(date +%s)

echo "Hoàn thành sau $((end_time - start_time)) giây!"
