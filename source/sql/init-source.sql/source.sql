-- CREATE TABLE IF NOT EXISTS users (
--     user_id VARCHAR(50) PRIMARY KEY,
--     full_name VARCHAR(100),
--     email VARCHAR(100),
--     phone VARCHAR(50),
--     created_at TIMESTAMP
-- );

-- CREATE TABLE IF NOT EXISTS products (
--     product_id VARCHAR(50) PRIMARY KEY,
--     product_name VARCHAR(100),
--     category VARCHAR(50),
--     price NUMERIC(10, 2)
-- );

-- CREATE TABLE IF NOT EXISTS orders (
--     order_id VARCHAR(50) PRIMARY KEY,
--     user_id VARCHAR(50),
--     product_id VARCHAR(50),
--     quantity INT,
--     total_amount NUMERIC(10, 2),
--     order_status VARCHAR(30),
--     created_at TIMESTAMP,
--     updated_at TIMESTAMP
-- );



CREATE SCHEMA IF NOT EXISTS data_mart;

CREATE TABLE IF NOT EXISTS data_mart.agg_daily_sales (
    order_date DATE PRIMARY KEY,
    total_orders INTEGER NOT NULL,
    total_items_sold INTEGER NOT NULL,
    total_revenue NUMERIC(12, 2) NOT NULL,
    avg_order_value NUMERIC(10, 2) NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS data_mart.agg_product_performance (
    product_id VARCHAR(50) PRIMARY KEY,
    product_name VARCHAR(100) NOT NULL,
    category VARCHAR(50) NOT NULL,
    total_units_sold INTEGER NOT NULL,
    total_revenue NUMERIC(12, 2) NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS data_mart.agg_user_analytics (
    user_id VARCHAR(50) PRIMARY KEY,
    full_name VARCHAR(100) NOT NULL,
    total_orders_count INTEGER NOT NULL,
    total_spent_amount NUMERIC(12, 2) NOT NULL,
    last_order_date TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);