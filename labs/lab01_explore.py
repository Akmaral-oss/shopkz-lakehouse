"""Шаг 3. Lab 01–04: исследование данных, схемы и типы, выражения и NULL, lazy evaluation.
Удобнее всего запускать по блокам в Jupyter/VS Code (# %% — разделитель ячеек)."""
# %% Lab 01 — чтение и исследование
import time
from decimal import Decimal
from pyspark.sql import Row, functions as F
from pyspark.sql.types import StructType, StructField, LongType, StringType, DecimalType
from shopkz.spark import get_spark
from shopkz.config import CFG

spark = get_spark("lab01")


def pg(table):
    return (spark.read.format("jdbc").option("url", CFG.pg_url)
            .option("user", CFG.pg_user).option("password", CFG.pg_password)
            .option("dbtable", table).load())


customers, orders = pg("customers"), pg("orders")
customers.printSchema()
print(orders.dtypes, orders.columns)
orders.show(5, truncate=False)
orders.describe("customer_id").show()
orders.summary("count", "min", "25%", "50%", "max").show()

customers.groupBy("city").count().orderBy(F.desc("count")).show()
orders.groupBy("status").count().show()
orders.groupBy("customer_id").count().orderBy(F.desc("count")).show(5)
customers.select("phone").sample(0.001, seed=1).show(20, False)

# %% Lab 02 — создание DataFrame, Decimal, timezone, ANSI
data = [(1, "Almaty", Decimal("1999.90")), (2, None, Decimal("10.10"))]
df1 = spark.createDataFrame(data, ["id", "city", "amount"])
df2 = spark.createDataFrame([{"id": 1, "city": "Almaty", "amount": Decimal("1999.90")}])
df3 = spark.createDataFrame([Row(id=1, city="Almaty", amount=Decimal("1999.90"))])
schema = StructType([
    StructField("id", LongType(), nullable=False),
    StructField("city", StringType(), True),
    StructField("amount", DecimalType(12, 2), True),
])
df4 = spark.createDataFrame(data, schema)
df5 = spark.sql("SELECT 1L AS id, 'Almaty' AS city, CAST(1999.90 AS DECIMAL(12,2)) AS amount")
for d in (df1, df4):
    d.printSchema()

spark.sql("SELECT 0.1D + 0.2D AS dbl, CAST(0.1 AS DECIMAL(10,2)) + CAST(0.2 AS DECIMAL(10,2)) AS dec").show()

ts = spark.sql("SELECT TIMESTAMP '2026-11-30 00:30:00+05:00' AS ts")
spark.conf.set("spark.sql.session.timeZone", "UTC");         ts.select("ts", F.to_date("ts")).show()
spark.conf.set("spark.sql.session.timeZone", "Asia/Almaty"); ts.select("ts", F.to_date("ts")).show()
spark.conf.set("spark.sql.session.timeZone", "UTC")
# UTC: 2026-11-29 19:30 → 29 ноября; Asia/Almaty: 2026-11-30 00:30 → 30 ноября

spark.sql("SELECT try_cast('abc' AS INT) AS a").show()
# spark.sql("SELECT CAST('abc' AS INT)").show()   # → [CAST_INVALID_INPUT] в ANSI-режиме Spark 4

# %% Lab 03 — выражения, фильтры, NULL
o = orders
o.select(F.col("order_id"), F.lower("status").alias("status")).show(3)
o.selectExpr("order_id", "lower(status) AS status").show(3)
o.select("order_id", F.expr("lower(status)").alias("status")).show(3)

o2 = o.withColumns({
    "status_norm": F.lower(F.trim("status")),
    "is_b2b": F.col("channel") == "b2b",
    "created_date": F.to_date("created_at"),
})
print(o2.filter(F.col("status_norm").isin("paid", "delivered") & ~F.col("is_b2b")).count())
print(o2.where(F.col("created_date").between("2026-11-01", "2026-11-30")).count())
print(customers.filter(F.col("email").rlike(r"^\s|[A-Z]")).count())

print(customers.filter(F.col("city") != "Almaty").count())              # NULL сюда НЕ попадут
print(customers.filter(~F.col("city").eqNullSafe("Almaty")).count())    # а сюда попадут
customers.select(F.count("*"), F.count("city")).show()

# %% Lab 04 — lazy evaluation, Jobs/Stages (смотрите вкладку Jobs в Spark UI)
spark.sparkContext.setJobDescription("A: трансформации")
t = time.time()
paid = orders.filter(F.lower("status") == "paid").select("order_id", "customer_id")
by_cust = paid.groupBy("customer_id").count()
print("Время:", round(time.time() - t, 3), "с")
by_cust.explain("formatted")

spark.sparkContext.setJobDescription("B: count")
by_cust.count()
spark.sparkContext.setJobDescription("C: show")
by_cust.show(5)
spark.sparkContext.setJobDescription("D: collect")
rows = by_cust.limit(10).collect()
print(spark.sparkContext.uiWebUrl)
