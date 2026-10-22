#!/bin/bash
# ==============================================================================
# SCRIPT 01: KHỞI TẠO VÀ TRIỂN KHAI HẠ TẦNG AWS BẰNG TERRAFORM
# ==============================================================================
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
TF_DIR="$PROJECT_ROOT/terraform"

echo "================================================================================"
echo "BẮT ĐẦU TRIỂN KHAI HẠ TẦNG BIG DATA VỚI TERRAFORM"
echo "================================================================================"

# 1. Kiểm tra AWS CLI & thông tin xác thực
echo "[1/4] Kiểm tra tài khoản AWS..."
if ! aws sts get-caller-identity >/dev/null 2>&1; then
    echo "LỖI: Chưa cấu hình AWS Credentials! Vui lòng chạy lệnh: aws configure"
    exit 1
fi
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
REGION=$(aws configure get region || echo "ap-southeast-1")
echo "--> Đang sử dụng AWS Account: $ACCOUNT_ID (Region: $REGION)"

# 2. Khởi tạo terraform.tfvars nếu chưa có
cd "$TF_DIR"
if [ ! -f "terraform.tfvars" ]; then
    echo "[2/4] Tạo file terraform.tfvars từ terraform.tfvars.example..."
    cp terraform.tfvars.example terraform.tfvars
fi

# 3. Khởi tạo Terraform
echo "[3/4] Chạy terraform init..."
terraform init

# 4. Áp dụng triển khai
echo "[4/4] Chạy terraform apply..."
terraform apply -auto-approve

echo "================================================================================"
echo "HẠ TẦNG ĐÃ ĐƯỢC KHỞI TẠO THÀNH CÔNG!"
echo "================================================================================"
terraform output
echo "================================================================================"
echo "LƯU Ý: EC2 Ingestion Node đang chạy và tự động nạp dữ liệu vào S3 Raw Bucket."
echo "Để kiểm tra quá trình nạp dữ liệu, chạy script: ./scripts/02_trigger_glue_job.sh"
echo "================================================================================"
