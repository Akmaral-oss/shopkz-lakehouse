"""Правила Silver для заказов — общие для полной загрузки (шаг 6) и инкремента (шаг 8)."""
from pyspark.sql import DataFrame, functions as F
from shopkz.transforms.cleaning import clean_name, clean_email, clean_phone, clean_city, to_local_date
from shopkz.transforms.dedup import latest_by_key


def build_customers(raw: DataFrame) -> DataFrame:
    return latest_by_key(raw, ["customer_id"], "updated_at").select(
        "customer_id", clean_name("full_name").alias("full_name"), clean_email("email").alias("email"),
        clean_phone("phone").alias("phone"), clean_city("city").alias("city"), "created_at", "updated_at")


def build_orders(raw: DataFrame, customer_map: DataFrame) -> DataFrame:
    """Последняя версия заказа, дубли клиентов → основной id, сироты помечены."""
    return (latest_by_key(raw, ["order_id"], "updated_at")
            .join(customer_map, "customer_id", "left")           # many-to-one: строк не прибавится
            .select("order_id",
                    F.coalesce("master_customer_id", "customer_id").alias("customer_id"),
                    F.lower(F.trim("status")).alias("status"), "channel", "created_at",
                    to_local_date("created_at").alias("created_date_local"), "updated_at",
                    F.col("master_customer_id").isNull().alias("is_orphan")))


def build_order_items(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(good, bad): позиции с количеством <= 0 уходят в карантин."""
    bad = raw.filter("quantity <= 0 OR quantity IS NULL")
    good = (raw.filter("quantity > 0")
            .withColumn("line_amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(14,2)")))
    return good, bad


def build_order_payments(raw: DataFrame) -> DataFrame:
    """Сразу сводим платежи до зерна «заказ», чтобы join не размножал строки."""
    return raw.groupBy("order_id").agg(
        F.sum("amount").cast("decimal(14,2)").alias("paid_amount"),
        F.count("*").cast("int").alias("payments_count"),
        F.collect_set("method").alias("methods"))
