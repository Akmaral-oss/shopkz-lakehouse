"""Шаг 6. Лаборатория JOIN: semi/anti, целостность, ловушка удвоения выручки, join по диапазону."""
# %%
from pyspark.sql import functions as F
from shopkz.spark import get_spark

spark = get_spark("lab06_joins")
o = spark.table("lake.silver.orders")
c = spark.table("lake.silver.customers")
i = spark.table("lake.silver.order_items")
raw_pay = spark.read.parquet("s3a://bronze/postgres/payments")        # сырые платежи, не агрегированы

# 1. semi / anti
with_orders = c.join(o, "customer_id", "left_semi").count()
without_orders = c.join(o, "customer_id", "left_anti").count()
assert with_orders + without_orders == c.count()

# 2. referential integrity
print("товары без справочника:", i.join(spark.table("lake.silver.products"), "product_id", "left_anti").count())

# 3. Ловушка удвоения выручки
paid_items = i.join(raw_pay.select("order_id"), "order_id", "left_semi")
revenue_items = paid_items.agg(F.sum("line_amount")).first()[0]
wrong = paid_items.join(raw_pay, "order_id").agg(F.sum("line_amount")).first()[0]
print(revenue_items, wrong, wrong / revenue_items)


# 4. Уникален ли ключ?
def is_unique(df, keys):
    return df.groupBy(*keys).count().filter("count > 1").limit(1).count() == 0


print(is_unique(raw_pay, ["order_id"]), is_unique(spark.table("lake.silver.order_payments"), ["order_id"]))

# 5. JOIN по диапазону
promo = spark.createDataFrame([("Black Friday", "2026-11-27", "2026-11-30"), ("11.11", "2026-11-11", "2026-11-11")],
                              "promo STRING, start_date STRING, end_date STRING") \
    .withColumns({"start_date": F.to_date("start_date"), "end_date": F.to_date("end_date")})
(o.join(F.broadcast(promo), o.created_date_local.between(promo.start_date, promo.end_date), "left")
  .groupBy("promo").count().show())
