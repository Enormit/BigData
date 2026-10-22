# 2. Công Nghệ Sử Dụng & Sơ Đồ Kiến Trúc Luồng Xử Lý

Tài liệu này đáp ứng chi tiết mục **1.5 (Công nghệ sử dụng)** và **1.6 (Sơ đồ luồng xử lý)** trong đề cương [`task.md`](file:///home/ubuntu/Big_Data/BigData/task.md).

---

## 1.5. Danh mục Công nghệ Sử dụng & Lý do Lựa chọn

Hệ thống được thiết kế theo chuẩn kiến trúc **Modern Data Lakehouse** trên nền tảng đám mây AWS, kết hợp công cụ **Infrastructure as Code (Terraform)** để tự động hóa toàn diện:

| Công nghệ / Dịch vụ | Vị trí trong Kiến trúc | Vai trò Kỹ thuật | Lý do Lựa chọn & Ưu thế Vượt trội |
| :--- | :--- | :--- | :--- |
| **AWS EC2 (Elastic Compute Cloud)** | Ingestion Layer | Nút nạp dữ liệu tốc độ cao (Ingestion Node) | Máy chủ đám mây sở hữu băng thông mạng lên tới 5 Gbps. Tải toàn bộ 5.5GB - 9GB dữ liệu từ Kaggle chỉ trong 1 - 2 phút và nạp vào S3 qua đường truyền nội bộ AWS trong 30 giây. Tiết kiệm băng thông máy tính cá nhân và tự động tắt nguồn (`shutdown -h now`) để chi phí chỉ mất khoảng $0.01. |
| **Amazon S3 (Simple Storage Service)** | Storage Layer | Hồ dữ liệu (Data Lake) 2 tầng: Raw Zone & Processed Zone | Độ bền bỉ 99.999999999% (11 số 9), khả năng mở rộng không giới hạn (đáp ứng đặc trưng Volume của Big Data). Miễn phí 100% chi phí nạp dữ liệu vào (Data Transfer In). Được khóa bảo vệ chống xóa (`prevent_destroy = true`) trong Terraform để giữ an toàn dữ liệu vĩnh viễn. |
| **AWS Glue (PySpark Engine)** | Distributed Processing Layer | Động cơ xử lý phân tán (Distributed ETL Engine) | Cung cấp cụm tính toán Apache Spark 3.3 / Python 3.10 hoàn toàn Serverless. Không cần tự cài đặt cụm Hadoop/HDFS/Spark phức tạp. Cấp phát linh hoạt 2 Workers `G.1X` chạy phân tán song song, tự động ngắt khi xong job, tối ưu chi phí tối đa ($0.44/DPU-giờ). Hỗ trợ chế độ Demo mode xử lý mẫu nhanh trong 1 - 2 phút. |
| **AWS Glue Data Catalog** | Metadata & Governance Layer | Kho siêu dữ liệu tập trung (Central Metastore) | Đóng vai trò Hive Metastore tập trung trên đám mây. Tự động lưu trữ thông tin bảng ngoại (`events`), schema cột và phân vùng, giúp các công cụ phân tích truy vấn dữ liệu trên S3 mà không cần di chuyển dữ liệu. |
| **Amazon Athena** | Analytics & Query Layer | Công cụ truy vấn tương tác Serverless (Presto / Trino) | Cho phép viết các truy vấn ANSI SQL tiêu chuẩn trực tiếp trên các tệp Parquet trong S3. Tính phí theo dung lượng quét ($5/TB). Nhờ định dạng Parquet nén Snappy và phân vùng, dung lượng quét giảm hơn 90%, chi phí mỗi câu query gần như bằng $0.00. |
| **HashiCorp Terraform** | Infrastructure as Code (IaC) | Quản trị mã nguồn hạ tầng tự động | Khởi tạo toàn bộ S3, EC2, IAM, Glue Job, Glue Catalog và Athena Workgroup chỉ với 1 lệnh (`terraform apply`). Đảm bảo khả năng tái lập 100% (Reproducibility), loại bỏ rủi ro thao tác tay (Click-ops) và bảo vệ an toàn dữ liệu. |
| **Amazon CloudWatch** | Monitoring & Observability | Giám sát, ghi log và đo lường hiệu năng | Lưu trữ log thực thi chi tiết của Glue Job, Spark UI event logs, theo dõi thời gian chạy (Execution Time), thông lượng xử lý (Throughput), và lượng tài nguyên worker được phân bổ. |

---

## 1.6. Sơ đồ Kiến trúc & Luồng Dữ liệu (End-to-End Data Flow)

### Sơ đồ Luồng Xử lý Tổng quan
```mermaid
flowchart LR
    subgraph S1 ["1. Thu thập & Nạp Dữ liệu"]
        Kaggle["Kaggle Dataset\n(5.5GB - 9GB CSV)"]
        EC2["EC2 Ingestion Node\n(t3.medium - 5 Gbps)\nAuto User-Data"]
        Kaggle ==>|curl / kaggle API\n(1 - 2 phút)| EC2
    end

    subgraph S2 ["2. Data Lake Lưu trữ Thô"]
        S3Raw[("Amazon S3 Raw Bucket\n(CSV thô - 42.4 triệu dòng)\n[Bảo vệ: prevent_destroy]")]
        EC2 ==>|aws s3 cp qua AWS Backbone\n(30 giây - $0 phí transfer)| S3Raw
    end

    subgraph S3 ["3. Xử lý Phân tán (PySpark)"]
        GlueJob["AWS Glue Job (PySpark)\n- Filter rỗng & price <= 0\n- Impute category & brand\n- Feature: year, month, hour, tier\n- Demo Mode: lấy mẫu nhanh\n- Full Mode: chạy 100%"]
        S3Raw ==>|Đọc phân tán CSV| GlueJob
    end

    subgraph S4 ["4. Data Lake Đã Tinh chế"]
        S3Proc[("Amazon S3 Processed Bucket\n(Parquet Snappy, Partitioned)\n[Bảo vệ: prevent_destroy]")]
        GlueCatalog[("AWS Glue Data Catalog\n(Database: ecom_bigdata_dev_db\nTable: events)")]
        GlueJob ==>|Ghi Parquet phân vùng\nyear / month / event_type| S3Proc
        GlueJob -.->|Đồng bộ Metadata| GlueCatalog
    end

    subgraph S5 ["5. Phân tích & Giám sát"]
        Athena["Amazon Athena\n(Serverless SQL Engine)"]
        CloudWatch["Amazon CloudWatch\n(Logs & Throughput Metrics)"]
        GlueCatalog --> Athena
        S3Proc -.->|Quét chỉ cột cần thiết| Athena
        GlueJob -.->|Emit Metrics JSON| CloudWatch
    end
```

### Chi tiết Các Giai đoạn trong Luồng Dữ liệu (Data Flow Steps):
1. **Giai đoạn Ingestion (Kaggle $\to$ EC2 $\to$ S3 Raw)**:
   - EC2 instance chạy kịch bản `user_data.sh.tpl`. Tải bộ dữ liệu `2019-Oct.csv` từ Kaggle, giải nén và đẩy toàn bộ tệp vào `s3://<raw-bucket>/input/2019-Oct.csv`.
   - EC2 ghi log tóm tắt kích thước và tốc độ truyền lên `s3://<raw-bucket>/logs/ingest_summary.txt`.
   - EC2 tự động tắt nguồn nhằm triệt tiêu chi phí phát sinh.
2. **Giai đoạn Distributed Processing (S3 Raw $\to$ AWS Glue $\to$ S3 Processed)**:
   - AWS Glue nạp file thô với `StructType` xác định trước để tối ưu hóa bộ nhớ Spark.
   - Thống kê toàn bộ số bản ghi thô nạp vào (`total_raw_count`).
   - Nếu `DEMO_MODE = true`, Spark trích xuất tập mẫu (mặc định 500,000 dòng) để demo nhanh và tiết kiệm DPU. Nếu `DEMO_MODE = false`, Spark xử lý toàn bộ 42.4 triệu dòng.
   - Thực thi làm sạch: Lọc các bản ghi thiếu thông tin cốt lõi, lọc giao dịch `price <= 0`, chuẩn hóa nhãn khuyết (`generic`, `unknown.category`), trích xuất nhánh danh mục và phân tầng giá (`budget`, `mid_range`, `premium`).
   - Ghi dữ liệu phân tán xuống `s3://<processed-bucket>/events/` dưới định dạng Columnar Parquet nén Snappy, phân chia theo 3 thư mục phân vùng: `year=2019/month=10/event_type={view, cart, purchase}/`.
3. **Giai đoạn Metadata Catalog & Interactive Analytics (S3 Processed $\to$ Athena)**:
   - Glue Data Catalog tự động liên kết cấu trúc thư mục S3 với bảng `events`.
   - Người dùng thực thi lệnh `MSCK REPAIR TABLE` để nạp các phân vùng.
   - Chạy 5 câu lệnh SQL phân tích nghiệp vụ trên Amazon Athena để trích xuất KPI doanh số, phễu hành vi người dùng, và khung giờ mua sắm cao điểm.
