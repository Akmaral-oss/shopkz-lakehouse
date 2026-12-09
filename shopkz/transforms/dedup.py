from pyspark.sql import DataFrame, Window, functions as F


def latest_by_key(df: DataFrame, keys: list[str], order_col: str) -> DataFrame:
    """Оставить последнюю версию записи по ключу."""
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def customer_master_map(customers: DataFrame) -> DataFrame:
    """Один человек = один email. Основной — самый ранний клиент с этим email."""
    w = Window.partitionBy("email").orderBy("created_at", "customer_id")
    with_email = customers.filter(F.col("email").isNotNull())
    return (with_email.select("customer_id", F.first("customer_id").over(w).alias("master_customer_id"))
            .unionByName(customers.filter(F.col("email").isNull())
                         .select("customer_id", F.col("customer_id").alias("master_customer_id"))))
