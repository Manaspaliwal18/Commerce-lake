-- =====================================================================
-- Commerce Lake — Gold Star Schema DDL (PostgreSQL)
-- Dimensions loaded first, then Fact tables referencing dimensions.
-- =====================================================================

CREATE TABLE IF NOT EXISTS dim_date (
    date_key        INT PRIMARY KEY,          -- YYYYMMDD
    full_date       DATE NOT NULL UNIQUE,
    year            INT NOT NULL,
    quarter         INT NOT NULL,
    month           INT NOT NULL,
    month_name      VARCHAR(12) NOT NULL,
    day             INT NOT NULL,
    day_of_week     INT NOT NULL,             -- 1 = Sunday .. 7 = Saturday (Spark)
    is_weekend      BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_customers (
    customer_id              VARCHAR(64) PRIMARY KEY,
    customer_unique_id       VARCHAR(64),
    customer_zip_code_prefix VARCHAR(10),
    customer_city            VARCHAR(100),
    customer_state           VARCHAR(4)
);

CREATE TABLE IF NOT EXISTS dim_products (
    product_id                    VARCHAR(64) PRIMARY KEY,
    product_category_name         VARCHAR(100),
    product_category_name_english VARCHAR(100),
    product_name_length           INT,
    product_description_length    INT,
    product_photos_qty            INT,
    product_weight_g              DOUBLE PRECISION,
    product_length_cm             DOUBLE PRECISION,
    product_height_cm             DOUBLE PRECISION,
    product_width_cm              DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS dim_sellers (
    seller_id              VARCHAR(64) PRIMARY KEY,
    seller_zip_code_prefix VARCHAR(10),
    seller_city            VARCHAR(100),
    seller_state           VARCHAR(4)
);

CREATE TABLE IF NOT EXISTS fact_orders (
    order_id                      VARCHAR(64) PRIMARY KEY,
    customer_id                   VARCHAR(64) REFERENCES dim_customers(customer_id),
    order_date_key                INT REFERENCES dim_date(date_key),
    order_status                  VARCHAR(32),
    order_purchase_timestamp      TIMESTAMP,
    order_approved_at             TIMESTAMP,
    order_delivered_carrier_date  TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP,
    delivery_delay_days           INT,
    is_delivered_late             BOOLEAN,
    item_count                    INT,
    total_items_price             DOUBLE PRECISION,
    total_freight_value           DOUBLE PRECISION,
    total_payment_value           DOUBLE PRECISION,
    payment_count                 INT,
    avg_review_score              DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS fact_order_items (
    order_id            VARCHAR(64) NOT NULL REFERENCES fact_orders(order_id),
    order_item_id       INT NOT NULL,
    product_id          VARCHAR(64) REFERENCES dim_products(product_id),
    seller_id           VARCHAR(64) REFERENCES dim_sellers(seller_id),
    customer_id         VARCHAR(64) REFERENCES dim_customers(customer_id),
    order_date_key      INT REFERENCES dim_date(date_key),
    shipping_limit_date TIMESTAMP,
    price               DOUBLE PRECISION,
    freight_value       DOUBLE PRECISION,
    item_total_value    DOUBLE PRECISION,
    PRIMARY KEY (order_id, order_item_id)
);

CREATE INDEX IF NOT EXISTS idx_fact_orders_date_key ON fact_orders(order_date_key);
CREATE INDEX IF NOT EXISTS idx_fact_orders_customer_id ON fact_orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_fact_orders_status ON fact_orders(order_status);
CREATE INDEX IF NOT EXISTS idx_fact_order_items_product_id ON fact_order_items(product_id);
CREATE INDEX IF NOT EXISTS idx_fact_order_items_seller_id ON fact_order_items(seller_id);
CREATE INDEX IF NOT EXISTS idx_fact_order_items_date_key ON fact_order_items(order_date_key);
