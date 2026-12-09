"""Шаг 1: проверка стенда.  python -m jobs.smoke_test"""
from shopkz.spark import get_spark, HADOOP_VER
from shopkz.config import CFG

spark = get_spark("smoke_test")
jvm = spark.sparkContext._jvm
hadoop = jvm.org.apache.hadoop.util.VersionInfo.getVersion()
print("Spark:", spark.version, "| Hadoop:", hadoop, "| hadoop-aws в конфиге:", HADOOP_VER)
if hadoop != HADOOP_VER:
    print(f"!!! Поменяйте HADOOP_VER в shopkz/spark.py на {hadoop}")
print("Spark UI:", spark.sparkContext.uiWebUrl)

df = spark.range(1000).withColumnRenamed("id", "n")

# 1. MinIO
df.write.mode("overwrite").parquet(f"{CFG.bronze}/_smoke")
assert spark.read.parquet(f"{CFG.bronze}/_smoke").count() == 1000
print("MinIO: OK")

# 2. Iceberg
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.tmp")
df.writeTo("lake.tmp.smoke").createOrReplace()
assert spark.table("lake.tmp.smoke").count() == 1000
print("Iceberg: OK")

# 3. PostgreSQL
ok = (spark.read.format("jdbc").option("url", CFG.pg_url)
      .option("user", CFG.pg_user).option("password", CFG.pg_password)
      .option("driver", "org.postgresql.Driver")
      .option("query", "SELECT 1 AS ok").load().first().ok)
assert ok == 1
print("PostgreSQL: OK")

# 4. ClickHouse
if CFG.ch_enabled:
    spark.sql("SHOW DATABASES IN ch").show()
    print("ClickHouse: OK")

print("Стенд работает")
input("Откройте Spark UI и нажмите Enter…")
spark.stop()
