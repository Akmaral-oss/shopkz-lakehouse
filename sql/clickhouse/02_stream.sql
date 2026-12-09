CREATE DATABASE IF NOT EXISTS mart;

-- Шаг 13: окна обновляются несколько раз (update mode) → ReplacingMergeTree оставляет последнюю версию.
-- Читать для дашборда с FINAL:
--   SELECT window_start, sum(paid_amount) FROM mart.orders_per_minute FINAL
--   WHERE window_start > now() - INTERVAL 1 HOUR GROUP BY window_start ORDER BY window_start;
CREATE TABLE IF NOT EXISTS mart.orders_per_minute (
    window_start DateTime,
    category LowCardinality(String),
    created UInt64,
    paid UInt64,
    paid_amount Decimal(18,2),
    version UInt64
) ENGINE = ReplacingMergeTree(version) ORDER BY (window_start, category);
