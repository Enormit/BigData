# Dự Án Big Data: Xử Lý Phân Tán & Lưu Trữ Dữ Liệu Thương Mại Điện Tử trên AWS

Dự án triển khai một hệ sinh thái phân tán hoàn chỉnh theo mô hình **Modern Data Lakehouse** cho giai đoạn **Storage $\to$ Processing** trên nền tảng điện toán đám mây **AWS**, được tự động hóa 100% bằng **Terraform (IaC)**.

---

## 🌟 Tính Năng Nổi Bật

1. **Thu thập dữ liệu tốc độ cao (High-Bandwidth EC2 Ingestion)**:
   - Sử dụng máy chủ EC2 (`t3.medium`, băng thông 5 Gbps) nạp toàn bộ bộ dữ liệu lớn từ Kaggle (~5.5GB - 9GB, 42.4 triệu dòng) vào S3 Raw Bucket trong vòng 1 - 2 phút qua mạng nội bộ AWS.
   - Tự động tắt máy (`shutdown`) ngay sau khi hoàn thành để tối ưu chi phí (~$0.01).
2. **Xử lý phân tán Serverless với AWS Glue (PySpark)**:
   - Động cơ Spark 3.3 phân tán với 2 Workers `G.1X` song song.
   - Làm sạch dữ liệu khuyết thiếu (`Veracity`), lọc giao dịch sai lệch, trích xuất thuộc tính thời gian và phân tầng giá bán.
   - Hỗ trợ chế độ **DEMO MODE linh hoạt**: Mặc định xử lý tập mẫu 500k bản ghi để kiểm thử và chụp minh chứng nhanh chóng trong 30 giây, hoặc chuyển đổi sang Full Mode 100% dữ liệu.
3. **Lưu trữ Tối ưu trên Data Lake (Parquet + Snappy + Partitioning)**:
   - Chuyển đổi từ CSV thô sang Columnar Parquet, giảm hơn **84% dung lượng lưu trữ** trên Amazon S3.
   - Phân vùng 3 tầng: `year=2019/month=10/event_type={view, cart, purchase}/`.
4. **Cơ chế Tự Động Bảo Lưu S3 Khi Destroy**:
   - Tự động bảo vệ và bảo lưu 100% dữ liệu S3 Raw và Processed khi chạy hủy tài nguyên tính phí thông qua script `./scripts/04_cleanup.sh`.
5. **Truy vấn Tức thì với Amazon Athena & Glue Catalog**:
   - Khai báo External Table tự động qua Terraform.
   - Bộ truy vấn SQL phân tích phễu chuyển đổi (Conversion Funnel), top thương hiệu doanh thu cao nhất và biểu đồ mua sắm theo khung giờ.

---

## 📂 Cấu Trúc Thư Mục Dự Án

```
/home/ubuntu/Big_Data/BigData/
├── terraform/                       # Toàn bộ mã nguồn Terraform IaC
│   ├── versions.tf                  # Khai báo phiên bản AWS Provider & Terraform
│   ├── variables.tf                 # Khai báo biến cấu hình (Region, EC2, Glue, Demo Mode)
│   ├── terraform.tfvars             # File cấu hình biến thực tế
│   ├── terraform.tfvars.example     # File mẫu cấu hình
│   ├── main.tf                      # Data sources và Random ID
│   ├── s3.tf                        # S3 Buckets (Raw, Processed, Artifacts)
│   ├── iam.tf                       # IAM Roles và Instance Profile cho EC2 & Glue
│   ├── ec2.tf                       # EC2 Ingestion Node, Security Group, User-Data
│   ├── glue.tf                      # AWS Glue Catalog Database, Table và Glue Job
│   ├── athena.tf                    # Athena Workgroup và 5 Named Queries
│   └── outputs.tf                   # Thông tin đầu ra sau khi triển khai
├── ec2_scripts/                     # Kịch bản chạy trên máy EC2 Ingestion
│   ├── user_data.sh.tpl             # Script cloud-init tự động kéo dữ liệu Kaggle vào S3
│   └── manual_ingest.sh             # Script nạp dữ liệu thủ công dự phòng
├── spark/                           # Mã nguồn PySpark ETL Job
│   └── etl_job.py                   # Script PySpark chuẩn hóa, làm sạch và ghi Parquet
├── scripts/                         # Bộ script tự động hóa vận hành từ máy quản trị
│   ├── 01_deploy_infra.sh           # Triển khai hạ tầng AWS bằng Terraform
│   ├── 02_trigger_glue_job.sh       # Kích hoạt và theo dõi Glue Job theo thời gian thực
│   ├── 03_collect_metrics.sh        # Tự động trích xuất chỉ số dung lượng và throughput
│   └── 04_cleanup.sh                # Quản lý dọn dẹp và TỰ ĐỘNG BẢO LƯU S3
├── sql/                             # Bộ truy vấn phân tích SQL trên Amazon Athena
│   ├── 01_create_table.sql          # DDL tạo bảng thủ công (nếu cần)
│   └── 02_analytical_queries.sql    # 6 câu lệnh SQL phân tích nghiệp vụ & benchmark
├── docs/                            # Toàn bộ tài liệu báo cáo bám sát đề cương task.md
│   ├── 01_input_output_spec.md      # Mục 1.3, 1.4: Đặc tả Input & Output chi tiết
│   ├── 02_tech_stack_architecture.md# Mục 1.5, 1.6: Công nghệ sử dụng & Sơ đồ luồng dữ liệu
│   ├── 03_experimental_results.md   # Mục 1.7: Before/After, Thống kê chất lượng & Năng lực phân tán
│   └── 04_reproducibility_guide.md  # Mục 1.8: Hướng dẫn tái lập toàn bộ quy trình từng bước
├── task.md                          # Đề cương yêu cầu ban đầu
└── README.md                        # Tài liệu tổng quan dự án
```

---

## 🚀 Hướng Dẫn Vận Hành Từng Bước

### 1. Chuẩn bị Môi trường
Cấu hình thông tin tài khoản AWS:
```bash
aws configure
```

### 2. Triển khai Hạ tầng
Chạy lệnh triển khai tự động:
```bash
./scripts/01_deploy_infra.sh
```
*Hạ tầng S3, IAM, Glue, Athena và EC2 Ingestion Node sẽ được dựng trong ~1 - 2 phút.*

### 3. Kiểm tra Nạp Dữ liệu từ EC2 vào S3
EC2 tự động tải và upload dữ liệu Kaggle lên S3 Raw:
```bash
RAW_BUCKET=$(cd terraform && terraform output -raw s3_raw_bucket)
aws s3 ls s3://${RAW_BUCKET}/input/
```

### 4. Kích hoạt Job Phân tán PySpark
```bash
./scripts/02_trigger_glue_job.sh
```
*Theo dõi tiến độ từ `RUNNING` $\to$ `SUCCEEDED`.*

### 5. Xem Thống kê Chất lượng & Năng lực Phân tán
```bash
./scripts/03_collect_metrics.sh
```

### 6. Truy vấn Phân tích trên Amazon Athena
Mở **Amazon Athena Console**, chọn Database `ecom_bigdata_dev_db` và chạy các câu query trong thư mục `sql/02_analytical_queries.sql`.

### 7. Dọn dẹp & Tự động Bảo lưu S3
```bash
./scripts/04_cleanup.sh
```
*Chọn **Tùy chọn 2** để hủy toàn bộ dịch vụ tính phí (EC2, Glue, Athena), đồng thời **BẢO LƯU 100% S3 VÀ DỮ LIỆU** an toàn trên AWS.*

---

## 📚 Bộ Tài Liệu Báo Cáo Chi Tiết
- [**Đặc tả Input & Output**](file:///home/ubuntu/Big_Data/BigData/docs/01_input_output_spec.md)
- [**Công nghệ & Sơ đồ Luồng Xử lý**](file:///home/ubuntu/Big_Data/BigData/docs/02_tech_stack_architecture.md)
- [**Kết quả Thực nghiệm & Minh chứng Khoa học**](file:///home/ubuntu/Big_Data/BigData/docs/03_experimental_results.md)
- [**Hướng dẫn Tái lập Toàn bộ Dự án**](file:///home/ubuntu/Big_Data/BigData/docs/04_reproducibility_guide.md)
