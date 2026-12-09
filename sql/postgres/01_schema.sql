-- Выполняется автоматически при первом docker compose up (пустой volume)
CREATE TABLE categories (
    category_id  INT PRIMARY KEY,
    name         TEXT NOT NULL
);
CREATE TABLE products (
    product_id   INT PRIMARY KEY,
    category_id  INT REFERENCES categories,
    name         TEXT NOT NULL,
    price        NUMERIC(12,2) NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE customers (
    customer_id  BIGINT PRIMARY KEY,
    full_name    TEXT,
    email        TEXT,
    phone        TEXT,
    city         TEXT,
    created_at   TIMESTAMPTZ NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL
);
CREATE TABLE orders (
    order_id     BIGINT PRIMARY KEY,
    customer_id  BIGINT,                      -- без FK: источник «грязный» нарочно
    status       TEXT NOT NULL,
    channel      TEXT NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL
);
CREATE TABLE order_items (
    order_id     BIGINT,
    line_no      INT,
    product_id   INT,
    quantity     INT,
    unit_price   NUMERIC(12,2),
    PRIMARY KEY (order_id, line_no)
);
CREATE TABLE payments (
    payment_id   BIGINT PRIMARY KEY,
    order_id     BIGINT,
    amount       NUMERIC(12,2),
    method       TEXT,
    paid_at      TIMESTAMPTZ
);
CREATE INDEX ON orders (updated_at);
CREATE INDEX ON customers (updated_at);
