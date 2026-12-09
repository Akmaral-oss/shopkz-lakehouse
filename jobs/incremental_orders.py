"""Шаг 8: инкремент заказов по updated_at + пересчёт затронутых дней в Gold.
python -m jobs.incremental_orders --run-date 2026-11-29"""
from pyspark.sql import functions as F
from shopkz.config import CFG
from shopkz.log import run_job, step
from shopkz.io.jdbc import Postgres
from shopkz.io.lake import merge_into
from shopkz.state import get_watermark, set_watermark
from shopkz.transforms import marts
from shopkz.transforms.orders import build_orders, build_order_items

LOOKBACK = "10 minutes"      # перекрытие: транзакции, закоммиченные с опозданием


def main(spark, log, args):
    pg, run_id = Postgres(spark), args.run_id

    # 1. Границы. Верхняя — время БАЗЫ на момент старта, а не max(updated_at) из данных
    low = get_watermark(spark, "pg.orders")
    high = str(pg.query("SELECT now()::timestamp(6) AS t").first().t)
    where = f"updated_at > TIMESTAMP '{low}' - INTERVAL '{LOOKBACK}' AND updated_at <= TIMESTAMP '{high}'"

    # 2. Extract → Bronze: каждый запуск — своя папка (можно переиграть любой запуск)
    with step(log, "extract increment"):
        inc = pg.read_table("public.orders", where=where, partition_column="order_id", num_partitions=4)
        path = f"{CFG.bronze}/postgres_inc/orders/_run_id={run_id}"
        inc.withColumn("_ingested_at", F.current_timestamp()).write.mode("overwrite").parquet(path)
        inc = spark.read.parquet(path).drop("_ingested_at")
        log.info(f"increment {low} → {high}: {inc.count()} rows")

    # 3. Silver: те же правила, что в полной загрузке
    with step(log, "merge silver.orders"):
        orders = build_orders(inc, spark.table("lake.silver.customer_map"))
        merge_into(spark, orders, "lake.silver.orders", ["order_id"])
        items_raw = pg.read_table("public.order_items",
                                  where=f"order_id IN (SELECT order_id FROM public.orders WHERE {where})")
        good, _ = build_order_items(items_raw)
        merge_into(spark, good, "lake.silver.order_items", ["order_id", "line_no"])

    # 4. ТОЛЬКО ПОСЛЕ успешной записи сдвигаем watermark
    set_watermark(spark, "pg.orders", high, run_id)

    # 5. Пересчитать в Gold только затронутые дни (включая маркетплейс за эти дни!)
    affected = [r.created_date_local for r in orders.select("created_date_local").distinct().collect()]
    log.info(f"affected days: {sorted(affected)}")
    if not affected or not spark.catalog.tableExists("lake.gold.fact_order_lines"):
        return
    with step(log, "recompute gold days"):
        spark.sql("""CREATE TABLE IF NOT EXISTS lake.gold.fact_order_lines_p
                     USING iceberg PARTITIONED BY (order_date)
                     AS SELECT * FROM lake.gold.fact_order_lines""")
        o = spark.table("lake.silver.orders").filter(F.col("created_date_local").isin(affected))
        items = spark.table("lake.silver.order_items").join(o.select("order_id"), "order_id", "left_semi")
        mp_o = spark.table("lake.silver.mp_orders").filter(
            F.to_date(F.from_utc_timestamp("created_at", "Asia/Almaty")).isin(affected))
        mp_i = spark.table("lake.silver.mp_order_items").join(mp_o.select("order_id"), "order_id", "left_semi")
        fact_part = marts.fact_order_lines(o, items, spark.table("lake.silver.products"), mp_o, mp_i)
        fact_part.writeTo("lake.gold.fact_order_lines_p").overwritePartitions()


if __name__ == "__main__":
    run_job("incremental_orders", main)
