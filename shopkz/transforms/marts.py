from pyspark.sql import DataFrame, Window, functions as F

REVENUE_STATUSES = ["paid", "delivered"]


def rev():                       # функция, а не константа: Column нельзя создавать до старта SparkSession
    return F.when(F.col("is_revenue"), F.col("line_amount"))


def fact_order_lines(orders, items, products, mp_orders, mp_items) -> DataFrame:
    """Зерно: одна строка заказа из любого канала."""
    cats = F.broadcast(products.select("product_id", "category"))
    web = (items.join(orders, "order_id")
           .join(cats, "product_id", "left")
           .select(F.col("order_id").cast("string").alias("order_id"), "line_no", "customer_id",
                   "product_id", "category", "quantity", "line_amount", "status", "channel",
                   F.col("created_date_local").alias("order_date")))
    mp = (mp_items.join(mp_orders.select("order_id", "customer_id", "created_at"), "order_id")
          .join(cats, "product_id", "left")
          .select("order_id", "line_no", "customer_id", "product_id", "category", "quantity",
                  (F.col("quantity") * F.col("price")).cast("decimal(14,2)").alias("line_amount"),
                  F.lit("paid").alias("status"), F.lit("marketplace").alias("channel"),
                  F.to_date(F.from_utc_timestamp("created_at", "Asia/Almaty")).alias("order_date")))
    return (web.unionByName(mp)
            .withColumn("is_revenue", F.col("status").isin(REVENUE_STATUSES)))


def daily_sales(fact: DataFrame) -> DataFrame:
    d = fact.groupBy("order_date", "channel").agg(
        F.countDistinct("order_id").alias("orders"),
        F.countDistinct(F.when(F.col("status") == "cancelled", F.col("order_id"))).alias("cancelled_orders"),
        F.sum(rev()).cast("decimal(18,2)").alias("revenue"),
        F.sum("line_amount").cast("decimal(18,2)").alias("gross_amount"),
    )
    w7 = Window.partitionBy("channel").orderBy("order_date").rowsBetween(-6, 0)
    return d.withColumn("revenue_ma7", F.avg("revenue").over(w7).cast("decimal(18,2)"))


def monthly_sales(fact: DataFrame) -> DataFrame:
    m = (fact.groupBy(F.trunc("order_date", "month").alias("month"))
             .agg(F.sum(rev()).cast("decimal(18,2)").alias("revenue")))
    w = Window.orderBy("month")
    return m.withColumns({
        "prev_revenue": F.lag("revenue").over(w),
        "mom_pct": F.round((F.col("revenue") / F.lag("revenue").over(w) - 1) * 100, 1),
        "running_revenue": F.sum("revenue").over(w.rowsBetween(Window.unboundedPreceding, 0)),
    })


def category_top_products(fact: DataFrame, n: int = 3) -> DataFrame:
    p = (fact.filter("is_revenue").groupBy("category", "product_id")
             .agg(F.sum("line_amount").alias("revenue")))
    w = Window.partitionBy("category").orderBy(F.desc("revenue"))
    return p.withColumn("rank", F.dense_rank().over(w)).filter(F.col("rank") <= n)


def customer_sales(fact: DataFrame) -> DataFrame:
    orders = (fact.filter("is_revenue").groupBy("customer_id", "order_id", "order_date")
                  .agg(F.sum("line_amount").alias("amount")))
    w = Window.partitionBy("customer_id").orderBy("order_date")
    o = orders.withColumn("days_since_prev", F.datediff("order_date", F.lag("order_date").over(w)))
    c = o.groupBy("customer_id").agg(
        F.count("*").alias("orders"), F.sum("amount").cast("decimal(18,2)").alias("lifetime_revenue"),
        F.min("order_date").alias("first_order"), F.max("order_date").alias("last_order"),
        F.round(F.avg("days_since_prev"), 1).alias("avg_days_between"))
    return c.withColumn("revenue_rank", F.rank().over(Window.orderBy(F.desc("lifetime_revenue"))))


def channel_pivot(fact: DataFrame) -> DataFrame:
    return (fact.filter("is_revenue").groupBy("order_date")
            .pivot("channel", ["web", "app", "b2b", "marketplace"])
            .agg(F.sum("line_amount")))


MARTS = {
    "daily_sales": daily_sales,
    "monthly_sales": monthly_sales,
    "category_top_products": category_top_products,
    "customer_sales": customer_sales,
    "channel_pivot": channel_pivot,
}
