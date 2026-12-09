"""Шаг 13: Kafka → Iceberg (сырые события) + минутные окна → ClickHouse.
python -m jobs.stream_orders                    # работает постоянно
python -m jobs.stream_orders --available-now    # обработать накопленное и выйти (для Airflow)"""
import sys
from pyspark.sql import functions as F
from shopkz.spark import get_spark
from shopkz.config import CFG

EVENT_SCHEMA = ("event_id STRING, order_id BIGINT, type STRING, product_id INT, "
                "amount DECIMAL(12,2), event_time TIMESTAMP")
ONCE = "--available-now" in sys.argv

spark = get_spark("stream_orders")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
spark.sql("""CREATE TABLE IF NOT EXISTS lake.bronze.order_events (
               event_id STRING, order_id BIGINT, type STRING, product_id INT, amount DECIMAL(12,2),
               event_time TIMESTAMP, kafka_partition INT, kafka_offset BIGINT, kafka_ts TIMESTAMP)
             USING iceberg PARTITIONED BY (hours(event_time))""")

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", CFG.kafka_servers)
       .option("subscribe", "order_events")
       .option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", 50_000)
       .load())

events = (raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"),
                     F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
                     F.col("timestamp").alias("kafka_ts"))
          .select("e.*", "kafka_partition", "kafka_offset", "kafka_ts")
          .filter(F.col("event_id").isNotNull()))

trigger = {"availableNow": True} if ONCE else {"processingTime": "1 minute"}

# Поток 1: сырые события → Iceberg
q_raw = (events.writeStream.format("iceberg").outputMode("append")
         .option("checkpointLocation", f"{CFG.checkpoints}/order_events_raw")
         .trigger(**trigger)
         .toTable("lake.bronze.order_events"))

# Поток 2: дедуп + stream-static join + минутные окна → ClickHouse
if CFG.ch_enabled:
    products = spark.table("lake.silver.products").select("product_id", "category")
    per_minute = (events
        .withWatermark("event_time", "10 minutes")
        .dropDuplicatesWithinWatermark(["event_id"])
        .join(F.broadcast(products), "product_id", "left")
        .groupBy(F.window("event_time", "1 minute").alias("w"), "category")
        .agg(F.count(F.when(F.col("type") == "created", 1)).alias("created"),
             F.count(F.when(F.col("type") == "paid", 1)).alias("paid"),
             F.sum(F.when(F.col("type") == "paid", F.col("amount"))).alias("paid_amount"))
        .select(F.col("w.start").alias("window_start"),
                F.coalesce("category", F.lit("unknown")).alias("category"),
                "created", "paid",
                F.coalesce("paid_amount", F.lit(0)).cast("decimal(18,2)").alias("paid_amount")))

    def to_clickhouse(batch_df, batch_id: int):
        """update-mode: окно приходит несколько раз; ReplacingMergeTree оставит последнюю версию."""
        (batch_df.withColumn("version", F.lit(batch_id).cast("long"))
                 .coalesce(1).writeTo("ch.mart.orders_per_minute").append())

    q_agg = (per_minute.writeStream.outputMode("update")
             .foreachBatch(to_clickhouse)
             .option("checkpointLocation", f"{CFG.checkpoints}/orders_per_minute")
             .trigger(**trigger)
             .start())

if ONCE:
    for q in spark.streams.active:
        q.awaitTermination()
else:
    spark.streams.awaitAnyTermination()
