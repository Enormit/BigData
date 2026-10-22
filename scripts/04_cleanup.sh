#!/bin/bash
# ==============================================================================
# SCRIPT 04: DỌN DẸP HẠ TẦNG VÀ TỰ ĐỘNG BẢO LƯU DATA LAKE S3
# ==============================================================================
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
TF_DIR="$PROJECT_ROOT/terraform"

cd "$TF_DIR"

echo "================================================================================"
echo "HỆ THỐNG QUẢN LÝ VÀ DỌN DẸP TÀI NGUYÊN AWS (TỰ ĐỘNG BẢO LƯU S3)"
echo "================================================================================"
echo "1. Chỉ tắt/hủy EC2 Ingestion Node (Tiết kiệm compute, giữ nguyên Glue & Data Lake)"
echo "2. [KHUYÊN DÙNG] HỦY COMPUTE & PROCESSED DATA (EC2, Glue, Athena, S3 Processed, IAM)"
echo "   --> CHỈ TỰ ĐỘNG BẢO LƯU DUY NHẤT S3 RAW BUCKET (DỮ LIỆU GỐC TẢI VỀ)!"
echo "3. Hủy triệt để tất cả tài nguyên (Xóa cả S3 Raw Bucket - Cần xác nhận)"
echo "4. Thoát (Không làm gì cả)"
echo "================================================================================"

read -p "Vui lòng chọn phương án (1/2/3/4): " choice

case $choice in
    1)
        echo "--> Đang hủy EC2 Ingestion Node..."
        terraform apply -var="enable_ec2_ingestion=false" -auto-approve
        echo "--> ĐÃ HỦY EC2 THÀNH CÔNG! Data Lake S3 và Glue Job vẫn sẵn sàng."
        ;;
    2)
        echo "--------------------------------------------------------------------------------"
        echo "BẮT ĐẦU QUY TRÌNH BẢO LƯU DUY NHẤT S3 RAW VÀ HỦY TOÀN BỘ PHẦN CÒN LẠI..."
        echo "--------------------------------------------------------------------------------"
        
        RAW_BUCKET=$(terraform output -raw s3_raw_bucket 2>/dev/null || echo "")
        PROC_BUCKET=$(terraform output -raw s3_processed_bucket 2>/dev/null || echo "")

        echo "[1/2] Đang tách S3 Raw Bucket ra khỏi danh sách quản lý để bảo lưu dữ liệu gốc..."
        terraform state rm \
            aws_s3_bucket.raw \
            aws_s3_bucket_server_side_encryption_configuration.raw \
            aws_s3_bucket_public_access_block.raw 2>/dev/null || true

        echo "[2/2] Đang hủy các dịch vụ tính phí và xóa S3 Processed Data..."
        terraform destroy -auto-approve

        echo "================================================================================"
        echo "XỬ LÝ THÀNH CÔNG VÀ CHÍNH XÁC THEO YÊU CẦU CỦA BẠN!"
        echo " - S3 Raw Bucket:       s3://$RAW_BUCKET/ (Chứa all raw data Kaggle) VẪN CÒN NGUYÊN VẸN."
        echo " - S3 Processed Bucket: s3://$PROC_BUCKET/ đã ĐƯỢC XÓA BỎ sạch sẽ."
        echo " - Toàn bộ dịch vụ tính phí (EC2, Glue, Athena) đã được HỦY SẠCH, không tốn chi phí nền!"
        echo "================================================================================"
        ;;
    3)
        echo "--------------------------------------------------------------------------------"
        echo "CẢNH BÁO NGUY HIỂM: BẠN ĐANG CHỌN XÓA TOÀN BỘ S3 BUCKET VÀ TẤT CẢ DỮ LIỆU!"
        echo "--------------------------------------------------------------------------------"
        read -p "Bạn có chắc chắn 100% muốn xóa sạch toàn bộ data không? (Nhập 'yes' để xác nhận): " confirm
        if [ "$confirm" = "yes" ]; then
            echo "Đang dọn sạch file trong S3 trước khi destroy..."
            RAW_BUCKET=$(terraform output -raw s3_raw_bucket 2>/dev/null || echo "")
            PROC_BUCKET=$(terraform output -raw s3_processed_bucket 2>/dev/null || echo "")
            if [ -n "$RAW_BUCKET" ]; then aws s3 rm "s3://$RAW_BUCKET" --recursive 2>/dev/null || true; fi
            if [ -n "$PROC_BUCKET" ]; then aws s3 rm "s3://$PROC_BUCKET" --recursive 2>/dev/null || true; fi

            terraform destroy -auto-approve
            echo "Đã xóa toàn bộ tài nguyên trên AWS."
        else
            echo "Đã hủy thao tác xóa triệt để."
        fi
        ;;
    4)
        echo "Thoát chương trình."
        exit 0
        ;;
    *)
        echo "Lựa chọn không hợp lệ."
        exit 1
        ;;
esac
