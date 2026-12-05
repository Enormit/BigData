-- ==============================================================================
-- BỘ 6 TRUY VẤN SO SÁNH TRƯỚC VS SAU CHUẨN HÓA (BEFORE VS AFTER) TRÊN AMAZON ATHENA
-- Database: ecom_bigdata_dev_db
--   - Trước chuẩn hóa (BEFORE): raw_events (CSV thô trên S3 Raw)
--   - Sau chuẩn hóa   (AFTER) : events     (Parquet nén Snappy + Partition trên S3 Processed)
-- Gợi ý: Chạy từng cặp (A và B) trên Athena Query Editor rồi đối chiếu:
--   (1) Kết quả dữ liệu (số dòng, giá trị lỗi)
--   (2) Time in queue / Run time & Data scanned (chi phí quét)
-- ==============================================================================


-- ==============================================================================
-- CẶP 1: KIỂM TRA CHẤT LƯỢNG DỮ LIỆU & ĐẾM LỖI (DATA QUALITY AUDIT)
-- ==============================================================================

-- [1A - BEFORE] Thống kê tổng số dòng và các lỗi dữ liệu trên bảng CSV thô
SELECT
    COUNT(*) AS total_records,
    SUM(CASE WHEN NULLIF(TRIM(category_code), '') IS NULL THEN 1 ELSE 0 END) AS null_category_count,
    SUM(CASE WHEN NULLIF(TRIM(brand), '') IS NULL THEN 1 ELSE 0 END) AS null_brand_count,
    SUM(CASE WHEN TRY_CAST(price AS DOUBLE) IS NULL OR TRY_CAST(price AS DOUBLE) <= 0 THEN 1 ELSE 0 END) AS invalid_price_count,
    SUM(CASE WHEN NULLIF(TRIM(user_id), '') IS NULL OR NULLIF(TRIM(product_id), '') IS NULL THEN 1 ELSE 0 END) AS missing_key_count
FROM ecom_bigdata_dev_db.raw_events;

-- [1B - AFTER] Thống kê tổng số dòng và kiểm tra lỗi sau khi qua Glue ETL (Parquet)
SELECT
    COUNT(*) AS total_records,
    SUM(CASE WHEN category_code IS NULL OR category_code = '' THEN 1 ELSE 0 END) AS null_category_count,
    SUM(CASE WHEN brand IS NULL OR brand = '' THEN 1 ELSE 0 END) AS null_brand_count,
    SUM(CASE WHEN price IS NULL OR price <= 0 THEN 1 ELSE 0 END) AS invalid_price_count,
    SUM(CASE WHEN user_id IS NULL OR product_id IS NULL THEN 1 ELSE 0 END) AS missing_key_count
FROM ecom_bigdata_dev_db.events;


-- ==============================================================================
-- CẶP 2: PHÂN TÍCH PHỄU CHUYỂN ĐỔI & TỔNG GIÁ TRỊ THEO LOẠI SỰ KIỆN
-- ==============================================================================

-- [2A - BEFORE] Thống kê phễu (view / cart / purchase) trên dữ liệu CSV thô chưa lọc
SELECT
    event_type,
    COUNT(*) AS total_events,
    COUNT(DISTINCT user_id) AS unique_users,
    ROUND(SUM(TRY_CAST(price AS DOUBLE)), 2) AS total_amount_usd
FROM ecom_bigdata_dev_db.raw_events
GROUP BY event_type
ORDER BY total_events DESC;

-- [2B - AFTER] Thống kê phễu (view / cart / purchase) trên dữ liệu Parquet sạch
SELECT
    event_type,
    COUNT(*) AS total_events,
    COUNT(DISTINCT user_id) AS unique_users,
    ROUND(SUM(price), 2) AS total_amount_usd
FROM ecom_bigdata_dev_db.events
GROUP BY event_type
ORDER BY total_events DESC;


-- ==============================================================================
-- CẶP 3: TOP 10 THƯƠNG HIỆU DOANH THU CAO NHẤT THÁNG 10/2019 (BENCHMARK TỐC ĐỘ & DATA SCANNED)
-- ==============================================================================

-- [3A - BEFORE] Truy vấn trên CSV thô (Athena phải quét toàn bộ file CSV & ép kiểu lúc đọc)
SELECT
    LOWER(TRIM(brand)) AS brand,
    COUNT(*) AS total_purchases,
    ROUND(SUM(TRY_CAST(price AS DOUBLE)), 2) AS total_revenue_usd,
    ROUND(AVG(TRY_CAST(price AS DOUBLE)), 2) AS avg_price_usd
FROM ecom_bigdata_dev_db.raw_events
WHERE event_type = 'purchase'
  AND event_time LIKE '2019-10%'
  AND NULLIF(TRIM(brand), '') IS NOT NULL
  AND TRY_CAST(price AS DOUBLE) > 0
GROUP BY LOWER(TRIM(brand))
ORDER BY total_revenue_usd DESC
LIMIT 10;

-- [3B - AFTER] Truy vấn trên Parquet phân vùng (Tận dụng Column Pruning + Partition Pruning)
SELECT
    brand,
    COUNT(*) AS total_purchases,
    ROUND(SUM(price), 2) AS total_revenue_usd,
    ROUND(AVG(price), 2) AS avg_price_usd
FROM ecom_bigdata_dev_db.events
WHERE year = '2019'
  AND month = '10'
  AND event_type = 'purchase'
  AND brand != 'generic'
GROUP BY brand
ORDER BY total_revenue_usd DESC
LIMIT 10;
