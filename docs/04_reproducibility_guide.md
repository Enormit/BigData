# 4. Hướng Dẫn Tái Lập Toàn Bộ Hệ Thống (Reproducibility Guide)

Tài liệu này đáp ứng chi tiết mục **1.8 (Khả năng tái lập)** trong đề cương [`task.md`](file:///home/ubuntu/Big_Data/BigData/task.md). Bất kỳ ai có tài khoản AWS và bộ mã nguồn này đều có thể tái lập 100% quy trình từ đầu đến cuối một cách tự động.

---

## 1. Yêu Cầu Môi Trường (Prerequisites)

- **Hệ điều hành**: Linux / macOS / Windows WSL2.
- **Công cụ cài sẵn**:
  - **AWS CLI v2**: Đã đăng nhập tài khoản có quyền quản trị IAM, S3, EC2, Glue, Athena (`aws configure`).
  - **Terraform**: Phiên bản `>= 1.5.0` (đã cài đặt tại `/usr/local/bin/terraform`).
  - **Bash**: Trình thông dịch shell tiêu chuẩn.

Kiểm tra nhanh phiên bản:
```bash
aws sts get-caller-identity
terraform -v
```

---

## 2. Hướng Dẫn Từng Bước Thực Thi (Step-by-Step Execution)

### Bước 1: Điều hướng vào thư mục dự án
```bash
cd /home/ubuntu/Big_Data/BigData
```

### Bước 2: Tùy chỉnh Cấu hình (Tùy chọn)
Mở file `terraform/terraform.tfvars` (đã được tạo sẵn từ `terraform.tfvars.example`):
```hcl
# Chọn Region gần nhất (ví dụ ap-southeast-1 Singapore hoặc us-east-1)
aws_region   = "ap-southeast-1"
project_name = "ecom-bigdata"
environment  = "dev"

# Nạp ALL DATA 1 lần duy nhất qua EC2 và tự động tắt máy
enable_ec2_ingestion = true
ec2_auto_shutdown    = true

# Chế độ DEMO: true = xử lý 500k bản ghi mẫu để demo nhanh và rẻ; false = xử lý 100%
glue_demo_mode  = true
glue_demo_limit = 500000
```

### Bước 3: Triển khai Hạ tầng Tự Động bằng Terraform
Chạy script triển khai tự động:
```bash
./scripts/01_deploy_infra.sh
```
*Script sẽ tự động:*
1. Kiểm tra kết nối tài khoản AWS.
2. Khởi tạo nhà cung cấp Terraform (`terraform init`).
3. Tạo 3 S3 Buckets, IAM Roles, Athena Workgroup, Glue Catalog Database & Table, và khởi chạy EC2 Ingestion Node.
4. Tự động đồng bộ file PySpark `spark/etl_job.py` lên S3 Artifacts Bucket.

### Bước 4: Kiểm tra Quá Trình Nạp Dữ Liệu của EC2 vào S3
EC2 Ingestion Node sẽ tự động kéo dữ liệu Kaggle và nạp vào S3 Raw Bucket. Bạn có thể kiểm tra tệp đã lên S3 bằng lệnh:
```bash
# Lấy tên raw bucket từ terraform
RAW_BUCKET=$(cd terraform && terraform output -raw s3_raw_bucket)

# Liệt kê file trong thư mục input
aws s3 ls s3://${RAW_BUCKET}/input/

# Xem tóm tắt tốc độ nạp dữ liệu từ EC2
aws s3 cp s3://${RAW_BUCKET}/logs/ingest_summary.txt -
```
*Lưu ý: Sau khi nạp xong, EC2 sẽ tự động tắt nguồn (`shutdown`) để không phát sinh chi phí duy trì!*

### Bước 5: Kích Hoạt Job Xử Lý Phân Tán AWS Glue
Chạy script kích hoạt và giám sát tiến độ:
```bash
./scripts/02_trigger_glue_job.sh
```
*Script sẽ:*
- Gửi lệnh `aws glue start-job-run` đến AWS Glue.
- In ra tiến độ theo thời gian thực mỗi 15 giây cho đến khi nhận được trạng thái `SUCCEEDED`.

### Bước 6: Trích Xuất Chỉ Số Minh Chứng & Hiệu Năng
Chạy script thu thập số liệu:
```bash
./scripts/03_collect_metrics.sh
```
*Kết quả sẽ hiển thị:*
- Kích thước S3 Raw vs S3 Processed.
- Tỷ lệ tiết kiệm dung lượng lưu trữ (%).
- Thời gian thực thi (Execution Time) và thông lượng (Throughput bản ghi/giây).

### Bước 7: Phân Tích & Truy Vấn trên Amazon Athena
Truy cập vào giao diện web **Amazon Athena Console** $\to$ Chọn Database `ecom_bigdata_dev_db` và Workgroup `ecom_bigdata_dev_wg`.
Bạn có thể chạy các câu lệnh SQL đã chuẩn bị sẵn trong `sql/02_analytical_queries.sql`:
1. Đồng bộ phân vùng:
   ```sql
   MSCK REPAIR TABLE ecom_bigdata_dev_db.events;
   ```
2. Phân tích phễu chuyển đổi:
   ```sql
   SELECT event_type, COUNT(*) AS total_events, COUNT(DISTINCT user_id) AS unique_active_users
   FROM ecom_bigdata_dev_db.events
   GROUP BY event_type;
   ```
3. Top doanh số thương hiệu:
   ```sql
   SELECT brand, ROUND(SUM(price), 2) AS total_revenue_usd
   FROM ecom_bigdata_dev_db.events
   WHERE event_type = 'purchase' AND brand != 'generic'
   GROUP BY brand
   ORDER BY total_revenue_usd DESC
   LIMIT 10;
   ```

---

## 3. Cơ Chế Tự Động Bảo Lưu Dữ Liệu S3 & Hướng Dẫn Dọn Dẹp (Cleanup)

### 3.1. Cơ chế Tự động Bảo lưu Duy nhất S3 Raw Bucket khi Destroy
Hệ thống được thiết kế chính xác theo nhu cầu: **Chỉ giữ lại S3 Raw chứa toàn bộ dữ liệu gốc từ Kaggle, còn S3 Processed và các tài nguyên tính phí khác sẽ được dọn sạch**:
1. **S3 Processed Bucket**: Cấu hình `force_destroy = true` trong `terraform/s3.tf` để tự động xóa sạch dữ liệu Parquet khi chạy destroy, tránh lãng phí dung lượng.
2. **S3 Raw Bucket**: Cấu hình `force_destroy = false` và được script `./scripts/04_cleanup.sh` tự động gỡ khỏi Terraform state (`terraform state rm aws_s3_bucket.raw ...`).
3. **Kết quả khi chạy Tùy chọn 2 trong `scripts/04_cleanup.sh`**:
   - Toàn bộ dịch vụ tính phí (EC2, Glue Job, Athena, IAM) và **S3 Processed Data đều được xóa bỏ sạch sẽ**.
   - **Chỉ DUY NHẤT S3 Raw Bucket (chứa 100% tệp gốc Kaggle do EC2 nạp vào) được BẢO LƯU NGUYÊN VẸN** trên tài khoản AWS của bạn!

### 3.2. Script Dọn dẹp Tài nguyên Tự động
Chỉ cần chạy 1 lệnh duy nhất:
```bash
./scripts/04_cleanup.sh
```
Hệ thống cung cấp menu tương tác:
- **Tùy chọn 1**: Hủy EC2 Ingestion Node (nếu chưa tự tắt).
- **Tùy chọn 2 [Khuyên dùng]**: Hủy toàn bộ dịch vụ và Processed data, **CHỈ BẢO LƯU DUY NHẤT S3 RAW BUCKET**.
- **Tùy chọn 3**: Xóa triệt để tất cả bao gồm cả S3 Raw (chỉ dùng khi muốn xóa sạch hoàn toàn tài khoản).

