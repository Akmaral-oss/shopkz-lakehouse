from pyspark.sql import DataFrame, SparkSession, functions as F

MP_SCHEMA = """
    order_id STRING,
    created_at STRING,
    customer STRUCT<id: BIGINT, city: STRING>,
    items ARRAY<STRUCT<product_id: INT, quantity: INT, price: DECIMAL(12,2)>>,
    delivery STRUCT<type: STRING, cost: DECIMAL(12,2)>,
    tags ARRAY<STRING>,
    _corrupt_record STRING
"""


def read_marketplace(spark: SparkSession, path: str) -> DataFrame:
    return (spark.read.schema(MP_SCHEMA)
            .option("mode", "PERMISSIVE").option("recursiveFileLookup", True)
            .json(path)
            .withColumn("_source_file", F.col("_metadata.file_path")))


def mp_orders(raw: DataFrame) -> DataFrame:
    """Заголовки заказов: одна строка на заказ, агрегаты по массиву без explode."""
    items = F.coalesce("items", F.array())
    return raw.filter(F.col("_corrupt_record").isNull()).select(
        "order_id",
        F.to_timestamp("created_at").alias("created_at"),              # смещение +05:00 учтётся → UTC
        F.col("customer.id").alias("customer_id"),
        F.col("customer.city").alias("city"),
        F.size(items).alias("items_count"),
        F.aggregate(items, F.lit(0).cast("decimal(14,2)"),
                    lambda acc, x: (acc + x.quantity * x.price).cast("decimal(14,2)")
                    ).alias("items_amount"),
        F.coalesce(F.col("delivery.cost"), F.lit(0)).cast("decimal(12,2)").alias("delivery_cost"),
        F.coalesce(F.array_contains("tags", "promo"), F.lit(False)).alias("is_promo"),
        F.size(F.filter(items, lambda x: x.quantity > 1)).alias("multi_qty_items"),
    )


def mp_order_items(raw: DataFrame) -> DataFrame:
    """Строки заказов: одна строка на товар; posexplode даёт номер позиции."""
    return (raw.filter(F.col("_corrupt_record").isNull())
            .select("order_id", F.posexplode_outer("items").alias("pos", "item"))
            .filter(F.col("item").isNotNull())
            .select("order_id", (F.col("pos") + 1).alias("line_no"), "item.*"))
