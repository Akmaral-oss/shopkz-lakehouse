from pyspark.sql import SparkSession, functions as F

DDL = """CREATE TABLE IF NOT EXISTS lake.meta.watermarks (
            source STRING, last_value TIMESTAMP, run_id STRING, updated_at TIMESTAMP) USING iceberg"""


def _ensure(spark: SparkSession):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.meta")
    spark.sql(DDL)


def get_watermark(spark: SparkSession, source: str, default: str = "1970-01-01 00:00:00") -> str:
    _ensure(spark)
    row = spark.table("lake.meta.watermarks").filter(F.col("source") == source).first()
    return str(row.last_value) if row else default


def set_watermark(spark: SparkSession, source: str, value: str, run_id: str):
    _ensure(spark)
    (spark.createDataFrame([(source, value, run_id)], "source STRING, last_value STRING, run_id STRING")
          .select("source", F.to_timestamp("last_value").alias("last_value"), "run_id",
                  F.current_timestamp().alias("updated_at"))
          .createOrReplaceTempView("_wm"))
    spark.sql("""MERGE INTO lake.meta.watermarks t USING _wm s ON t.source = s.source
                 WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
