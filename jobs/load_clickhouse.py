"""Шаг 7.5: Gold → ClickHouse (полная перезаливка витрины).  python -m jobs.load_clickhouse --run-date 2026-11-15"""
from pyspark.sql import functions as F
from shopkz.config import CFG
from shopkz.log import run_job, step
from shopkz.io.clickhouse import ch_exec


def main(spark, log, args):
    if not CFG.ch_enabled:
        log.warning("CLICKHOUSE_ENABLED=false — пропускаю")
        return
    with step(log, "daily_sales → ClickHouse"):
        daily = (spark.table("lake.gold.daily_sales")
                 .withColumns({"orders": F.col("orders").cast("long"),
                               "cancelled_orders": F.col("cancelled_orders").cast("long")}))
        ch_exec("TRUNCATE TABLE IF EXISTS mart.daily_sales")
        daily.coalesce(2).writeTo("ch.mart.daily_sales").append()   # мало партиций → мало INSERT → мало parts

    with step(log, "check"):
        gold = spark.table("lake.gold.daily_sales").agg(F.count("*"), F.sum("revenue")).first()
        ch = spark.table("ch.mart.daily_sales").agg(F.count("*"), F.sum("revenue")).first()
        log.info(f"gold={tuple(gold)}, clickhouse={tuple(ch)}")
        if gold[0] != ch[0]:
            raise RuntimeError("Число строк в ClickHouse не совпадает с Gold")


if __name__ == "__main__":
    run_job("load_clickhouse", main)
