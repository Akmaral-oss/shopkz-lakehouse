from decimal import Decimal
from pyspark.sql import functions as F
from shopkz.transforms import marts


def test_daily_sales_counts_only_revenue_statuses(spark):
    fact = spark.createDataFrame([
        ("1", "web", "paid", Decimal("100.00"), "2026-11-01"),
        ("1", "web", "paid", Decimal("50.00"), "2026-11-01"),        # вторая строка того же заказа
        ("2", "web", "cancelled", Decimal("999.00"), "2026-11-01"),
    ], "order_id STRING, channel STRING, status STRING, line_amount DECIMAL(14,2), order_date STRING")
    fact = fact.withColumns({"order_date": F.to_date("order_date"),
                             "is_revenue": F.col("status").isin("paid", "delivered")})
    r = marts.daily_sales(fact).first()
    assert (r.orders, r.cancelled_orders, r.revenue, r.gross_amount) == (2, 1, Decimal("150.00"), Decimal("1149.00"))


def test_fact_has_no_row_multiplication(spark):
    orders = spark.createDataFrame(
        [(1, 10, "paid", "web", "2026-11-01")],
        "order_id BIGINT, customer_id BIGINT, status STRING, channel STRING, created_date_local STRING"
    ).withColumn("created_date_local", F.to_date("created_date_local"))
    items = spark.createDataFrame(
        [(1, 1, 5, 2, Decimal("10.00"), Decimal("20.00")), (1, 2, 6, 1, Decimal("5.00"), Decimal("5.00"))],
        "order_id BIGINT, line_no INT, product_id INT, quantity INT, unit_price DECIMAL(12,2), line_amount DECIMAL(14,2)")
    products = spark.createDataFrame([(5, "Лапша"), (6, "Чай")], "product_id INT, category STRING")
    mp_orders = spark.createDataFrame([], "order_id STRING, customer_id BIGINT, created_at TIMESTAMP")
    mp_items = spark.createDataFrame([], "order_id STRING, line_no INT, product_id INT, quantity INT, price DECIMAL(12,2)")
    fact = marts.fact_order_lines(orders, items, products, mp_orders, mp_items)
    assert fact.count() == items.count()
    assert fact.agg(F.sum("line_amount")).first()[0] == Decimal("25.00")
