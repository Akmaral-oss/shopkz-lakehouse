"""Шаг 9. Лаборатория производительности. Запускайте эксперименты по одному и смотрите Spark UI."""
# %% Инструмент замера + синтетика
import time
from pyspark.sql import functions as F
from shopkz.spark import get_spark

spark = get_spark("perf_lab", {"spark.driver.memory": "4g"})
RESULTS = []


def bench(name: str, df, conf: dict | None = None):
    """Выполнить DataFrame целиком (формат noop ничего не пишет) и запомнить время."""
    old = {k: spark.conf.get(k, None) for k in (conf or {})}
    for k, v in (conf or {}).items():
        spark.conf.set(k, v)
    spark.sparkContext.setJobDescription(name)
    t = time.time()
    df.write.format("noop").mode("overwrite").save()
    sec = round(time.time() - t, 1)
    for k, v in old.items():
        spark.conf.unset(k) if v is None else spark.conf.set(k, v)
    RESULTS.append((name, sec))
    print(f"{name:<45} {sec:>6} s")


N = 20_000_000
facts = (spark.range(N)
    .withColumn("customer_id", F.when(F.rand(1) < 0.3, F.lit(1)).otherwise((F.rand(2) * 20000).cast("long") + 2))
    .withColumn("amount", (F.rand(3) * 10000).cast("decimal(12,2)")))
facts.write.mode("overwrite").parquet("s3a://bronze/_perf/facts")
facts = spark.read.parquet("s3a://bronze/_perf/facts")
customers = spark.table("lake.silver.customers")
no_aqe = {"spark.sql.adaptive.enabled": "false", "spark.sql.autoBroadcastJoinThreshold": "-1"}

# %% E1. Число shuffle-партиций
agg = facts.groupBy("customer_id").agg(F.sum("amount"))
for n in ("1", "8", "200", "2000"):
    bench(f"E1 shuffle.partitions={n}", agg, {"spark.sql.shuffle.partitions": n, "spark.sql.adaptive.enabled": "false"})
bench("E1 2000 + AQE coalesce", agg, {"spark.sql.shuffle.partitions": "2000", "spark.sql.adaptive.enabled": "true"})

# %% E2. Стратегии JOIN
j = facts.join(customers, "customer_id")
bench("E2 sort-merge (broadcast выключен)", j, no_aqe)
bench("E2 broadcast hint", facts.join(F.broadcast(customers), "customer_id"), no_aqe)
bench("E2 shuffle_hash hint", facts.join(customers.hint("shuffle_hash"), "customer_id"), no_aqe)
facts.join(F.broadcast(customers), "customer_id").explain()

# %% E3. Skew: AQE, salting, двухфазная агрегация
skew_conf = {"spark.sql.autoBroadcastJoinThreshold": "-1", "spark.sql.adaptive.enabled": "true",
             "spark.sql.adaptive.skewJoin.enabled": "true",
             "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "3",
             "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "32m"}
bench("E3 AQE skew join", j, skew_conf)

SALT = 16
f_s = facts.withColumn("salt", F.when(F.col("customer_id") == 1, (F.rand() * SALT).cast("int")).otherwise(0))
c_s = customers.withColumn("salt", F.explode(F.when(F.col("customer_id") == 1,
                                                    F.sequence(F.lit(0), F.lit(SALT - 1))).otherwise(F.array(F.lit(0)))))
bench("E3 salting", f_s.join(c_s, ["customer_id", "salt"]), no_aqe)

two_phase = (facts.withColumn("salt", (F.rand() * SALT).cast("int"))
             .groupBy("customer_id", "salt").agg(F.sum("amount").alias("s"))
             .groupBy("customer_id").agg(F.sum("s").alias("amount")))
bench("E3 groupBy обычный", facts.groupBy("customer_id").agg(F.sum("amount")), no_aqe)
bench("E3 groupBy двухфазный", two_phase, no_aqe)

# %% E4. Pushdown и pruning vs UDF
o = spark.table("lake.silver.orders")
o.filter("created_at >= '2026-11-01'").select("order_id", "status").explain("formatted")
bench("E4 фильтр по партиции", o.filter("created_at >= '2026-11-01'"))
bench("E4 фильтр через UDF (без pruning)",
      o.filter(F.udf(lambda ts: ts is not None and ts.month == 11, "boolean")("created_at")))

# %% E5. Повторное вычисление и cache
expensive = facts.join(F.broadcast(customers), "customer_id").withColumn("x", F.sha2(F.col("email"), 256))
t = time.time(); expensive.groupBy("city").count().collect(); expensive.groupBy("customer_id").count().collect()
print("без cache:", round(time.time() - t, 1))
expensive.cache().count()
t = time.time(); expensive.groupBy("city").count().collect(); expensive.groupBy("customer_id").count().collect()
print("с cache:", round(time.time() - t, 1))
expensive.unpersist()

# %% E6. Мелкие файлы
facts.repartition(2000).write.mode("overwrite").parquet("s3a://bronze/_perf/small")
facts.repartition(8).write.mode("overwrite").parquet("s3a://bronze/_perf/big")
bench("E6 чтение 2000 файлов", spark.read.parquet("s3a://bronze/_perf/small"))
bench("E6 чтение 8 файлов", spark.read.parquet("s3a://bronze/_perf/big"))

# %% E7. coalesce vs repartition
heavy = facts.withColumn("h", F.sha2(F.col("id").cast("string"), 512))
bench("E7 coalesce(1)", heavy.coalesce(1))
bench("E7 repartition(1)", heavy.repartition(1))

# %% Итог
for name, sec in RESULTS:
    print(f"| {name} | {sec} |")
