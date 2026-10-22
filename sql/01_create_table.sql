-- ==============================================================================
-- DDL KHỞI TẠO EXTERNAL TABLE TRÊN AMAZON ATHENA / GLUE DATA CATALOG
-- ==============================================================================
-- Lưu ý: Bảng này đã được tự động tạo sẵn bởi Terraform (glue.tf).
-- File này dùng trong trường hợp muốn tạo lại thủ công trên Athena Query Editor.

CREATE EXTERNAL TABLE IF NOT EXISTS ecom_bigdata_dev_db.events (
  event_time STRING,
  event_timestamp TIMESTAMP,
  product_id BIGINT,
  category_id BIGINT,
  category_code STRING,
  main_category STRING,
  sub_category STRING,
  brand STRING,
  price DOUBLE,
  price_tier STRING,
  user_id BIGINT,
  user_session STRING,
  day STRING,
  hour INT,
  day_of_week STRING
)
PARTITIONED BY (
  year STRING,
  month STRING,
  event_type STRING
)
STORED AS PARQUET
LOCATION 's3://<YOUR_PROCESSED_BUCKET_NAME>/events/'
TBLPROPERTIES (
  'parquet.compression' = 'SNAPPY'
);

-- Đồng bộ siêu dữ liệu phân vùng từ S3 vào Athena
MSCK REPAIR TABLE ecom_bigdata_dev_db.events;
