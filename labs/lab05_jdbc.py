"""Шаг 4. Лаборатория JDBC: параллелизм, skew на чтении, pushdown."""
# %%
import time
from pyspark.sql import functions as F
from shopkz.spark import get_spark
from shopkz.io.jdbc import Postgres

spark = get_spark("lab05_jdbc")
pg = Postgres(spark)

for n in (1, 4, 8, 16):
    t = time.time()
    df = pg.read_table("public.order_items", partition_column="order_id", num_partitions=n)
    df.write.mode("overwrite").format("noop").save()
    print(n, "partitions:", round(time.time() - t, 1), "s")

# %% Распределение строк по партициям — равномерно ли?
df = pg.read_table("public.orders", partition_column="customer_id", num_partitions=8)
df.groupBy(F.spark_partition_id().alias("pid")).count().orderBy("pid").show()

# %% Pushdown: какие фильтры ушли в PostgreSQL?
pg.read_table("public.orders").filter("channel = 'b2b'").select("order_id").explain()
