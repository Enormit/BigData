-- ==============================================================================
-- BỘ TRUY VẤN PHÂN TÍCH DỮ LIỆU THƯƠNG MẠI ĐIỆN TỬ TRÊN AMAZON ATHENA
-- ==============================================================================
-- Database: ecom_bigdata_dev_db
-- Table:    events

-- ------------------------------------------------------------------------------
-- TRUY VẤN 1: ĐỒNG BỘ PHÂN VÙNG (PARTITION DISCOVERY)
-- Mục đích: Quét thư mục S3 Processed để nạp các phân vùng year, month, event_type vào Catalog
-- ------------------------------------------------------------------------------
MSCK REPAIR TABLE ecom_bigdata_dev_db.events;

-- ------------------------------------------------------------------------------
-- TRUY VẤN 2: KIỂM CHỨNG SCHEMA VÀ DỮ LIỆU ĐÃ LÀM SẠCH (DATA VALIDATION)
-- Mục đích: Kiểm tra 20 bản ghi tinh chế đầu tiên, xác nhận các trường null đã được chuẩn hóa
-- ------------------------------------------------------------------------------
SELECT
    event_timestamp,
    event_type,
    product_id,
    brand,
    main_category,
    sub_category,
    price,
    price_tier,
    user_id,
    user_session,
    year,
    month
FROM ecom_bigdata_dev_db.events
ORDER BY event_timestamp DESC
LIMIT 20;

-- ------------------------------------------------------------------------------
-- TRUY VẤN 3: PHÂN TÍCH PHỄU CHUYỂN ĐỔI (CONVERSION FUNNEL: VIEW -> CART -> PURCHASE)
-- Mục đích: Đo lường tổng số sự kiện, số người dùng duy nhất và tỷ lệ chuyển đổi
-- ------------------------------------------------------------------------------
SELECT
    event_type,
    COUNT(*) AS total_events,
    COUNT(DISTINCT user_id) AS unique_active_users,
    COUNT(DISTINCT user_session) AS unique_sessions,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER(), 2) AS event_percentage
FROM ecom_bigdata_dev_db.events
GROUP BY event_type
ORDER BY total_events DESC;

-- ------------------------------------------------------------------------------
-- TRUY VẤN 4: TOP 10 THƯƠNG HIỆU DOANH THU CAO NHẤT (TOP REVENUE BRANDS)
-- Mục đích: Tính toán tổng giá trị giao dịch và giá trung bình sản phẩm theo từng hãng
-- ------------------------------------------------------------------------------
SELECT
    brand,
    COUNT(*) AS total_orders,
    ROUND(SUM(price), 2) AS total_revenue_usd,
    ROUND(AVG(price), 2) AS avg_item_price_usd,
    ROUND(MIN(price), 2) AS min_price_usd,
    ROUND(MAX(price), 2) AS max_price_usd
FROM ecom_bigdata_dev_db.events
WHERE event_type = 'purchase'
  AND brand != 'generic'
GROUP BY brand
ORDER BY total_revenue_usd DESC
LIMIT 10;

-- ------------------------------------------------------------------------------
-- TRUY VẤN 5: PHÂN TÍCH KHUNG GIỜ MUA SẮM CAO ĐIỂM (PEAK SHOPPING HOURS)
-- Mục đích: Xác định thời điểm khách hàng mua sắm sôi động nhất trong ngày để tối ưu chiến dịch
-- ------------------------------------------------------------------------------
SELECT
    hour,
    COUNT(*) AS total_actions,
    SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END) AS total_views,
    SUM(CASE WHEN event_type = 'cart' THEN 1 ELSE 0 END) AS total_carts,
    SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS total_purchases,
    ROUND(SUM(CASE WHEN event_type = 'purchase' THEN price ELSE 0.0 END), 2) AS hourly_revenue_usd
FROM ecom_bigdata_dev_db.events
GROUP BY hour
ORDER BY hour ASC;

-- ------------------------------------------------------------------------------
-- TRUY VẤN 6: ĐO LƯỜNG HIỆU NĂNG & TIẾT KIỆM CHI PHÍ QUÉT DỮ LIỆU (BENCHMARK)
-- Mục đích: Thể hiện ưu thế của Parquet + Partition Pruning. Chỉ quét phân vùng purchase thay vì toàn bộ dữ liệu.
-- ------------------------------------------------------------------------------
SELECT
    main_category,
    price_tier,
    COUNT(*) AS purchase_count,
    ROUND(SUM(price), 2) AS total_revenue
FROM ecom_bigdata_dev_db.events
WHERE year = '2019'
  AND month = '10'
  AND event_type = 'purchase'
GROUP BY main_category, price_tier
ORDER BY total_revenue DESC;
