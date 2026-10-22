#!/bin/bash
curl -L -o ~/Downloads/ecommerce-behavior-data-from-multi-category-store.zip\
  https://www.kaggle.com/api/v1/datasets/download/mkechinov/ecommerce-behavior-data-from-multi-category-store



User user_id during session user_session added to shopping cart (property event_type is equal cart) product product_id of brand brand of category category_code (category_code) with price price at event_time



### task Storage --> processing Làm sạch, chuẩn hóa, kết hợp và tổng hợp dữ liệu lớn 
- Sản phẩm tối thiểu : Job xử lý phân tán; dữ liệu trước/sau xử lý; thống kê chất lượng và thời gian xử lý.


1.3. Input
Mô tả nguồn dữ liệu, cách thu thập, định dạng, schema, số lượng bản ghi/khối lượng dữ
liệu, tốc độ phát sinh (nếu có), các trường dữ liệu chính và ví dụ bản ghi.
1.4. Output
Mô tả chính xác kết quả đầu ra: dữ liệu đã lưu, bảng dữ liệu đã xử lý, KPI, mô hình,
dashboard, API hoặc hành động. Nêu định dạng và ví dụ đầu ra.
1.5. Công nghệ sử dụng
Liệt kê từng công nghệ và giải thích vai trò. Không chấp nhận chỉ liệt kê tên công cụ mà
không mô tả lý do lựa chọn và vị trí trong kiến trúc.
1.6. Sơ đồ luồng xử lý
Có sơ đồ kiến trúc hoặc data-flow từ input đến output, thể hiện thành phần, luồng dữ
liệu, giao thức/định dạng chính và nơi xử lý/lưu trữ.
1.7. Kết quả demo/thực nghiệm
Có bằng chứng quy trình hoạt động: log, ảnh chụp, dashboard, dữ liệu trước/sau, số liệu
throughput/latency/thời gian xử lý, kết quả truy vấn hoặc kết quả phân tích phù hợp.
1.8. Khả năng tái lập
Nộp mã nguồn/cấu hình cần thiết, hướng dẫn chạy, yêu cầu môi trường và dữ liệu mẫu
hoặc script sinh dữ liệu để người khác có thể kiểm tra.


## 2. Cách làm 
Hướng dẫn cách làm chi tiết từng bướcBước 1: Thiết lập Data Lake cơ bản với Amazon S3 (Storage)Tạo 2 bucket trên S3: s3://ecom-raw-data-tencuaban và s3://ecom-processed-data-tencuaban.Sử dụng tài khoản AWS root hoặc IAM User để tải bộ dữ liệu Thương mại điện tử lớn (ví dụ từ Kaggle, dung lượng 5GB - 15GB) lên thư mục ecom-raw-data. Việc upload khối lượng lớn dữ liệu thô này chính là bằng chứng trực tiếp cho đặc trưng Volume của Big Data.   Bước 2: Xử lý dữ liệu phân tán với AWS Glue (Processing)
Thay vì tự cài đặt cụm EMR phức tạp, bạn dùng AWS Glue (tích hợp sẵn PySpark) để xử lý.Vào AWS Glue Studio, tạo một Spark script editor job.Viết mã nguồn PySpark để đọc dữ liệu từ thư mục raw:Làm sạch (Veracity): Viết logic xử lý các trường dữ liệu rỗng (null), lọc bỏ các bản ghi giao dịch không hợp lệ, hoặc chuẩn hóa định dạng thời gian của các sự kiện clickstream.   Chuyển đổi: Ép kiểu dữ liệu (casting) từ chuỗi sang số hoặc ngày tháng.Ghi dữ liệu (Write): Cấu hình job Spark ghi kết quả sang bucket ecom-processed-data với định dạng tối ưu Parquet.   Chia phân vùng (Partitioning): Bắt buộc cấu hình ghi theo cấu trúc phân vùng, ví dụ: partitionBy("year", "month", "category").   Bước 3: Truy xuất và Phân tích với Amazon Athena (Analytics)
Để chứng minh dữ liệu đã lưu có thể truy xuất được (đáp ứng yêu cầu sản phẩm tối thiểu):   Mở Amazon Athena, khai báo một bảng ngoại (External Table) trỏ đến thư mục ecom-processed-data trên S3.Viết các câu lệnh SQL để truy vấn thống kê dữ liệu. Ví dụ: Viết câu lệnh đếm tổng số lượng đơn hàng, tính tổng doanh thu theo tháng, hoặc truy vấn hành vi khách hàng áp dụng voucher cho từng ngành hàng cụ thể. Nhờ dữ liệu đã chuyển sang Parquet, Athena sẽ quét và trả kết quả cực kỳ nhanh. 
#### Minh chứng cần làm
Phần minh chứng cho giai đoạn Storage → Processing yêu cầu trình bày cụ thể sự biến đổi của dữ liệu, các chỉ số làm sạch và hiệu năng thực thi của hệ thống phân tán.   
1. Dữ liệu trước và sau xử lý (Before vs. After)Dữ liệu thô (Trước xử lý): Tồn tại dưới dạng các file CSV hoặc JSON khổng lồ trên S3 Raw Zone, chứa nhiều nhiễu hoặc dữ liệu khuyết thiếu. Trong báo cáo, bạn cần trích xuất một bản ghi lỗi làm ví dụ.   Ví dụ bản ghi JSON thô: {"order_id": "8821", "product": "Herbal Health Tea - OZOVN STORE", "category": "null", "price": "NaN", "discount_voucher": "FEELEX_PROMO", "delivery_region": "Ho Chi Minh City", "timestamp": "2026-08-15T14:30:00Z"}.Dữ liệu tinh chế (Sau xử lý): Bản ghi sau khi qua AWS Glue (PySpark) được làm sạch, ép kiểu dữ liệu chuẩn, và ghi xuống S3 Processed Zone dưới định dạng columnar Parquet. Các trường rỗng (null, NaN) đã được gán giá trị mặc định hoặc nội suy, và dữ liệu được lưu đúng schema vào các thư mục phân vùng như delivery_region=Ho Chi Minh City/year=2026/month=08/. Bạn cần chụp ảnh màn hình dạng bảng hoặc DataFrame.show() để so sánh đối chiếu.   
2. Thống kê chất lượng dữ liệu
Để chứng minh job xử lý hoạt động hiệu quả, bạn sử dụng các hàm count() trong mã nguồn PySpark để xuất ra các log thống kê chất lượng:   Tổng số bản ghi đầu vào: Ví dụ: Hệ thống đọc 15.000.000 dòng từ 5GB file gốc.   Số lượng bản ghi dị thường: Phát hiện và loại bỏ/chuẩn hóa 250.000 dòng thiếu giá sản phẩm, sai định dạng ngày tháng hoặc tài khoản bot.   Số bản ghi hợp lệ đầu ra: 14.750.000 dòng được lưu thành công vào Data Lake.   Tỷ lệ tối ưu lưu trữ: So sánh trực tiếp trên giao diện Amazon S3 để thấy không gian lưu trữ giảm mạnh (ví dụ: từ 5GB tệp thô xuống còn 800MB tệp Parquet).   
3. Thống kê thời gian xử lý và năng lực phân tán
Kết quả thực nghiệm phải có các số liệu đo lường cụ thể lấy từ AWS CloudWatch hoặc giao diện Spark UI:   Thời gian thực thi (Execution Time): Ghi nhận tổng thời gian AWS Glue hoàn thành job xử lý lô dữ liệu khổng lồ (ví dụ: 3 phút 45 giây).   Thông lượng xử lý (Throughput): Tính toán tốc độ xử lý trung bình (ví dụ: hệ thống đạt thông lượng 66.000 bản ghi/giây).   Khả năng mở rộng (Scale/Distribution): Cung cấp ảnh chụp log Spark UI thể hiện số lượng worker nodes, Tasks, và Stages được cấp phát chạy song song để minh chứng cho năng lực xử lý phân tán thay vì xử lý đơn luồng.   