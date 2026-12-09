"""Шаг 7: Silver → Gold (факт + 5 витрин) со сверкой.  python -m jobs.silver_to_gold --run-date 2026-11-15"""
from pyspark.sql import functions as F
from shopkz.log import run_job, step
from shopkz.transforms import marts

MAX_DIFF = 0.01


def main(spark, log, args):
    t = spark.table
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")

    with step(log, "fact_order_lines"):
        fact = marts.fact_order_lines(t("lake.silver.orders"), t("lake.silver.order_items"),
                                      t("lake.silver.products"), t("lake.silver.mp_orders"),
                                      t("lake.silver.mp_order_items"))
        fact.writeTo("lake.gold.fact_order_lines").using("iceberg").createOrReplace()
        fact = t("lake.gold.fact_order_lines")        # дальше читаем готовый факт, а не пересчитываем joins

    for name, fn in marts.MARTS.items():
        with step(log, name):
            fn(fact).writeTo(f"lake.gold.{name}").using("iceberg").createOrReplace()

    with step(log, "reconciliation"):
        fact_rev = fact.filter("is_revenue AND channel != 'marketplace'").agg(F.sum("line_amount")).first()[0] or 0
        paid = (t("lake.silver.order_payments")
                .join(t("lake.silver.orders").filter("status IN ('paid','delivered')"), "order_id", "left_semi")
                .agg(F.sum("paid_amount")).first()[0] or 0)
        diff = abs(fact_rev - paid) / paid if paid else 0
        log.info(f"fact={fact_rev}, payments={paid}, diff={diff:.4%}")
        if diff > MAX_DIFF:
            raise RuntimeError(f"Выручка и платежи расходятся на {diff:.2%} — разберитесь (шаг 7.4 гайда)")


if __name__ == "__main__":
    run_job("silver_to_gold", main)
