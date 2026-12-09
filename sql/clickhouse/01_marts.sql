CREATE DATABASE IF NOT EXISTS mart;

CREATE TABLE IF NOT EXISTS mart.daily_sales (
    order_date Date,
    channel LowCardinality(String),
    orders UInt64,
    cancelled_orders UInt64,
    revenue Decimal(18,2),
    gross_amount Decimal(18,2),
    revenue_ma7 Decimal(18,2)
) ENGINE = MergeTree PARTITION BY toYYYYMM(order_date) ORDER BY (order_date, channel);
