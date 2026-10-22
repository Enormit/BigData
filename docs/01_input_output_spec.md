# 1. Đặc tả Dữ liệu Đầu vào và Đầu ra (Input & Output Specification)

Tài liệu này đáp ứng chi tiết mục **1.3 (Input)** và **1.4 (Output)** trong đề cương [`task.md`](file:///home/ubuntu/Big_Data/BigData/task.md).

---

## 1.3. Đặc tả Dữ liệu Đầu vào (Input Specification)

### 1. Nguồn Dữ liệu & Phương thức Thu thập
- **Tên bộ dữ liệu**: eCommerce behavior data from multi-category store
- **Nguồn phát hành**: Nền tảng Kaggle (Tác giả: Michael Kechinov - REES46 Marketing Platform).
- **Phương thức thu thập**: 
  - Khởi tạo một nút nạp dữ liệu tốc độ cao **AWS EC2 Ingestion Node** (`t3.medium`, 35GB EBS gp3) thông qua Terraform.
  - EC2 sử dụng băng thông đám mây 5 Gbps để tải toàn bộ tệp dữ liệu gốc từ Kaggle (`2019-Oct.csv`), giải nén và đẩy trực tiếp (1 lần duy nhất) qua mạng nội bộ AWS Backbone vào **Amazon S3 Raw Bucket** (`s3://<project>-raw-<id>/input/2019-Oct.csv`).
  - Sau khi hoàn thành nạp 100% dữ liệu vào S3, EC2 tự động kích hoạt lệnh tắt nguồn (`shutdown -h now`) để tiết kiệm chi phí.

### 2. Định dạng, Dung lượng và Khối lượng Dữ liệu
- **Định dạng gốc**: CSV (Comma-Separated Values), mã hóa UTF-8.
- **Kích thước tệp thô**: **~5.5 GB** (đối với tệp `2019-Oct.csv`) hoặc **~9.0 GB** (đối với tệp `2019-Nov.csv`).
- **Số lượng bản ghi**: **42,448,764 dòng** (~42.4 triệu sự kiện clickstream thương mại điện tử).
- **Tốc độ phát sinh**: Dữ liệu ghi nhận theo thời gian thực (hàng trăm sự kiện mỗi giây trong các khung giờ cao điểm).

### 3. Cấu trúc Schema Dữ liệu Thô (9 trường gốc)

| Tên trường | Kiểu dữ liệu gốc | Ràng buộc / Tính chất | Mô tả nghiệp vụ |
| :--- | :--- | :--- | :--- |
| `event_time` | String | Bắt buộc | Thời điểm phát sinh sự kiện (định dạng: `yyyy-MM-dd HH:mm:ss UTC`). |
| `event_type` | String | Bắt buộc | Loại hành vi: `view` (xem), `cart` (thêm vào giỏ), `purchase` (mua hàng). |
| `product_id` | Long / Int | Bắt buộc | Mã định danh duy nhất của sản phẩm. |
| `category_id` | Long | Không bắt buộc | Mã định danh danh mục sản phẩm (dãy số 64-bit). |
| `category_code` | String | Chứa giá trị rỗng/null | Đường dẫn phân cấp danh mục (ví dụ: `electronics.smartphone`). Rất nhiều bản ghi bị khuyết thiếu (`null`). |
| `brand` | String | Chứa giá trị rỗng/null | Thương hiệu sản phẩm (ví dụ: `samsung`, `apple`). Chứa nhiều giá trị khuyết thiếu. |
| `price` | Double / Float | Chứa giá trị lỗi | Giá bán niêm yết (USD). Có một số dòng mang giá trị âm hoặc bằng 0 do lỗi hệ thống. |
| `user_id` | Long / Int | Bắt buộc | Mã định danh duy nhất của người dùng. |
| `user_session` | String (UUID) | Bắt buộc | Mã phiên truy cập của người dùng. |

### 4. Ví dụ Bản ghi Dữ liệu Thô (Trước xử lý - Before)
```csv
event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session
2019-10-01 00:00:00 UTC,view,44600062,2103807459595387724,,,35.79,541312140,72d76f9f-0e78-450e-9e28-0de354ce0fb8
2019-10-01 00:00:01 UTC,view,3900821,2053013552326770905,appliances.environment.water_heater,aqua,33.20,554748717,9333dfbd-b87a-4708-9857-649ecac5015e
2019-10-01 00:00:02 UTC,cart,1004237,2053013555631882655,electronics.smartphone,apple,-15.00,512724629,0c294025-b072-4d7a-a719-725fb18e692f
```
*Nhận xét về lỗi*:
- Bản ghi 1: Thiếu cả `category_code` và `brand` (trống rỗng).
- Bản ghi 3: Trường `price` mang giá trị lỗi âm (`-15.00`), cần phải loại bỏ hoặc lọc nhiễu.

---

## 1.4. Đặc tả Dữ liệu Đầu ra (Output Specification)

### 1. Nơi Lưu trữ và Cơ chế Phân vùng
- **Vị trí lưu trữ**: **Amazon S3 Processed Data Lake** (`s3://<project>-processed-<id>/events/`).
- **Định dạng tệp**: Columnar **Parquet**, nén bằng thuật toán **Snappy**.
- **Cấu trúc phân vùng (Partitioning)**: Phân cấp 3 tầng theo thời gian và hành vi:
  ```
  s3://<processed-bucket>/events/year=2019/month=10/event_type=view/
  s3://<processed-bucket>/events/year=2019/month=10/event_type=cart/
  s3://<processed-bucket>/events/year=2019/month=10/event_type=purchase/
  ```
- **Bảng dữ liệu quản lý**: Bảng ngoại vi `events` trong **AWS Glue Data Catalog** / **Amazon Athena Database** (`ecom_bigdata_dev_db`).

### 2. Schema Dữ liệu Tinh chế Sau Xử lý (Enriched Schema - 15 trường)

| Tên trường | Kiểu dữ liệu | Nguồn gốc / Phương pháp chuẩn hóa |
| :--- | :--- | :--- |
| `event_timestamp` | Timestamp | Ép kiểu từ `event_time` sang `yyyy-MM-dd HH:mm:ss UTC`. |
| `event_time` | String | Giữ nguyên chuỗi gốc phục vụ tra cứu. |
| `product_id` | Bigint | Mã sản phẩm hợp lệ. |
| `category_id` | Bigint | Mã danh mục. |
| `category_code` | String | Nếu rỗng gán nhãn `"unknown.category"`, chuẩn hóa chữ thường. |
| `main_category` | String | **[Trích xuất mới]** Tách nhánh cấp 1 (ví dụ: `electronics`). |
| `sub_category` | String | **[Trích xuất mới]** Tách nhánh cấp 2 (ví dụ: `smartphone`). |
| `brand` | String | Nếu rỗng gán nhãn `"generic"`, chuẩn hóa chữ thường. |
| `price` | Double | Chỉ giữ các giao dịch hợp lệ có `price > 0.0`. |
| `price_tier` | String | **[Phân khúc mới]** Phân hạng: `budget` (<$50), `mid_range` ($50-$300), `premium` (>$300). |
| `user_id` | Bigint | Mã khách hàng. |
| `user_session` | String | Mã phiên giao dịch. |
| `day` | String | **[Tạo mới]** Ngày trong tháng (`01` đến `31`). |
| `hour` | Int | **[Tạo mới]** Khung giờ trong ngày (`0` đến `23`). |
| `day_of_week` | String | **[Tạo mới]** Thứ trong tuần (`Mon`, `Tue`,...). |
| *`year`* | String | *Khóa phân vùng cấp 1* (`2019`). |
| *`month`* | String | *Khóa phân vùng cấp 2* (`10`). |
| *`event_type`* | String | *Khóa phân vùng cấp 3* (`view`, `cart`, `purchase`). |

### 3. Ví dụ Bản ghi Dữ liệu Sau Xử lý (Sau xử lý - After)
```json
{
  "event_timestamp": "2019-10-01 00:00:01.000",
  "event_time": "2019-10-01 00:00:01 UTC",
  "product_id": 3900821,
  "category_id": 2053013552326770905,
  "category_code": "appliances.environment.water_heater",
  "main_category": "appliances",
  "sub_category": "environment",
  "brand": "aqua",
  "price": 33.20,
  "price_tier": "budget",
  "user_id": 554748717,
  "user_session": "9333dfbd-b87a-4708-9857-649ecac5015e",
  "day": "01",
  "hour": 0,
  "day_of_week": "Tue",
  "year": "2019",
  "month": "10",
  "event_type": "view"
}
```

### 4. Các Chỉ số Nghiệp vụ & KPI Đầu ra Đạt được
1. **Chỉ số phễu chuyển đổi (Conversion Funnel KPI)**: Đo lường chính xác tỷ lệ rớt giá trị từ `view` $\to$ `cart` $\to$ `purchase`.
2. **Top thương hiệu dẫn đầu doanh số**: Xếp hạng doanh thu thực tế theo ngành hàng và thương hiệu.
3. **Biểu đồ khung giờ mua sắm cao điểm (Peak Shopping Hours)**: Xác định khung giờ phát sinh nhiều giao dịch thanh toán nhất để phân bổ hạ tầng và chiến dịch tiếp thị.
4. **Tối ưu hóa không gian lưu trữ và chi phí**: Dung lượng giảm **~80% - 85%** nhờ chuyển từ CSV sang Parquet Snappy; Athena chỉ quét lượng nhỏ dữ liệu cần thiết giúp giảm chi phí truy vấn đến 90%.
