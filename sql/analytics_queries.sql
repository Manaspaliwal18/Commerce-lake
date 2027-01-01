-- =====================================================================
-- Commerce Lake — Sample Business Analytics Queries
-- =====================================================================

-- 1. Monthly Revenue & Order Volume
SELECT
    d.year,
    d.month,
    d.month_name,
    COUNT(DISTINCT f.order_id) AS total_orders,
    ROUND(SUM(f.total_payment_value)::numeric, 2) AS total_revenue
FROM fact_orders f
JOIN dim_date d ON f.order_date_key = d.date_key
WHERE f.order_status = 'delivered'
GROUP BY d.year, d.month, d.month_name
ORDER BY d.year, d.month;

-- 2. Late Delivery Rate by Customer State
SELECT
    c.customer_state,
    COUNT(*) AS delivered_orders,
    SUM(CASE WHEN f.is_delivered_late THEN 1 ELSE 0 END) AS late_orders,
    ROUND(
        100.0 * SUM(CASE WHEN f.is_delivered_late THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0),
        2
    ) AS late_delivery_pct,
    ROUND(AVG(f.delivery_delay_days)::numeric, 2) AS avg_delay_days
FROM fact_orders f
JOIN dim_customers c ON f.customer_id = c.customer_id
WHERE f.order_status = 'delivered'
GROUP BY c.customer_state
ORDER BY late_delivery_pct DESC
LIMIT 10;

-- 3. Top 10 Product Categories by Gross Item Revenue
SELECT
    p.product_category_name_english AS category,
    COUNT(*) AS items_sold,
    ROUND(SUM(fi.item_total_value)::numeric, 2) AS gross_revenue
FROM fact_order_items fi
JOIN dim_products p ON fi.product_id = p.product_id
GROUP BY p.product_category_name_english
ORDER BY gross_revenue DESC
LIMIT 10;

-- 4. Top 10 Sellers by Total Sales & Average Review Score
SELECT
    s.seller_id,
    s.seller_state,
    COUNT(DISTINCT fi.order_id) AS orders_fulfilled,
    ROUND(SUM(fi.price)::numeric, 2) AS total_product_sales,
    ROUND(AVG(fo.avg_review_score)::numeric, 2) AS avg_review_score
FROM fact_order_items fi
JOIN dim_sellers s ON fi.seller_id = s.seller_id
JOIN fact_orders fo ON fi.order_id = fo.order_id
GROUP BY s.seller_id, s.seller_state
ORDER BY total_product_sales DESC
LIMIT 10;

-- 5. Average Review Score: On-Time vs Late Deliveries
SELECT
    f.is_delivered_late,
    COUNT(*) AS order_count,
    ROUND(AVG(f.avg_review_score)::numeric, 2) AS avg_review_score
FROM fact_orders f
WHERE f.order_status = 'delivered'
  AND f.avg_review_score IS NOT NULL
GROUP BY f.is_delivered_late;
