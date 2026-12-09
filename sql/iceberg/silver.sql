-- Схема Silver — контракт для всех, кто читает данные. Выполняется в начале bronze_to_silver.
CREATE NAMESPACE IF NOT EXISTS lake.silver;

CREATE TABLE IF NOT EXISTS lake.silver.customers (
    customer_id BIGINT, full_name STRING, email STRING, phone STRING, city STRING,
    created_at TIMESTAMP, updated_at TIMESTAMP
) USING iceberg TBLPROPERTIES ('format-version'='2');

CREATE TABLE IF NOT EXISTS lake.silver.customer_map (
    customer_id BIGINT, master_customer_id BIGINT
) USING iceberg;

CREATE TABLE IF NOT EXISTS lake.silver.orders (
    order_id BIGINT, customer_id BIGINT, status STRING, channel STRING,
    created_at TIMESTAMP, created_date_local DATE, updated_at TIMESTAMP,
    is_orphan BOOLEAN
) USING iceberg PARTITIONED BY (months(created_at))
  TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='merge-on-read');

CREATE TABLE IF NOT EXISTS lake.silver.order_items (
    order_id BIGINT, line_no INT, product_id INT, quantity INT,
    unit_price DECIMAL(12,2), line_amount DECIMAL(14,2)
) USING iceberg PARTITIONED BY (bucket(16, order_id));

CREATE TABLE IF NOT EXISTS lake.silver.order_payments (
    order_id BIGINT, paid_amount DECIMAL(14,2), payments_count INT, methods ARRAY<STRING>
) USING iceberg;

CREATE TABLE IF NOT EXISTS lake.silver.products (
    product_id INT, name STRING, category STRING, price DECIMAL(12,2)
) USING iceberg;

CREATE TABLE IF NOT EXISTS lake.silver.mp_orders (
    order_id STRING, created_at TIMESTAMP, customer_id BIGINT, city STRING,
    items_count INT, items_amount DECIMAL(14,2), delivery_cost DECIMAL(12,2),
    is_promo BOOLEAN, multi_qty_items INT
) USING iceberg PARTITIONED BY (months(created_at));

CREATE TABLE IF NOT EXISTS lake.silver.mp_order_items (
    order_id STRING, line_no INT, product_id INT, quantity INT, price DECIMAL(12,2)
) USING iceberg;

CREATE TABLE IF NOT EXISTS lake.silver.partner_sales (
    chain STRING, store_code STRING, sale_date DATE, product_id INT, qty INT,
    revenue DECIMAL(14,2), _source_file STRING
) USING iceberg PARTITIONED BY (sale_date);
