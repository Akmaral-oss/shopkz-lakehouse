"""Шаг 10. Python UDF vs native vs Pandas UDF; applyInPandas."""
# %%
import time
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.functions import udf, pandas_udf
from shopkz.spark import get_spark

spark = get_spark("lab10_udf")


def bench(name, df):
    t = time.time()
    df.write.format("noop").mode("overwrite").save()
    print(f"{name:<20} {time.time() - t:6.1f} s")


items = spark.table("lake.silver.order_items")
for _ in range(4):
    items = items.unionByName(items)            # ×16


@udf("string")
def price_band_udf(price):
    if price is None:
        return None
    price = float(price)
    return "cheap" if price < 1000 else "medium" if price < 5000 else "expensive"


price_band_native = (F.when(F.col("unit_price") < 1000, "cheap")
                      .when(F.col("unit_price") < 5000, "medium")
                      .when(F.col("unit_price").isNotNull(), "expensive"))


@pandas_udf("string")
def price_band_pandas(price: pd.Series) -> pd.Series:
    p = price.astype("float64")
    return pd.cut(p, [-float("inf"), 1000, 5000, float("inf")], right=False,
                  labels=["cheap", "medium", "expensive"]).astype("string")


bench("UDF python", items.withColumn("band", price_band_udf("unit_price")))
bench("UDF pandas", items.withColumn("band", price_band_pandas("unit_price")))
bench("native when", items.withColumn("band", price_band_native))

a = items.select(price_band_udf("unit_price").alias("b"))
b = items.select(price_band_native.alias("b"))
assert a.exceptAll(b).count() == 0

items.withColumn("band", price_band_udf("unit_price")).explain()      # BatchEvalPython
items.withColumn("band", price_band_pandas("unit_price")).explain()   # ArrowEvalPython
items.withColumn("band", price_band_native).explain()                 # CASE WHEN в Project

# %% applyInPandas: аномальные дни продаж по товару (z-score)
daily = (spark.table("lake.gold.fact_order_lines").filter("is_revenue")
         .groupBy("product_id", "order_date").agg(F.sum("quantity").alias("qty")))


def anomalies(pdf: pd.DataFrame) -> pd.DataFrame:
    mean, std = pdf["qty"].mean(), pdf["qty"].std(ddof=0) or 1.0
    pdf["z"] = (pdf["qty"] - mean) / std
    return pdf[pdf["z"].abs() > 3][["product_id", "order_date", "qty", "z"]]


result = daily.groupBy("product_id").applyInPandas(
    anomalies, schema="product_id INT, order_date DATE, qty LONG, z DOUBLE")
result.orderBy(F.desc(F.abs("z"))).show()
