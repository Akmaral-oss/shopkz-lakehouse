"""Шаг 6: Bronze → Silver (Iceberg, MERGE).  python -m jobs.bronze_to_silver --run-date 2026-11-15"""
from pyspark.sql import functions as F
from shopkz.config import CFG
from shopkz.log import run_job, step
from shopkz.io.bronze import read_bronze
from shopkz.io.fs import exists
from shopkz.io.lake import run_sql_file, merge_into
from shopkz.quality import run_checks
from shopkz.transforms.dedup import customer_master_map
from shopkz.transforms.orders import build_customers, build_orders, build_order_items, build_order_payments
from shopkz.transforms.partner_sales import parse_partner_sales
from shopkz.transforms.marketplace import mp_orders, mp_order_items

STATUSES = ["paid", "delivered", "cancelled", "new", "refunded"]


def main(spark, log, args):
    d, run_id = args.run_date, args.run_id
    run_sql_file(spark, "sql/iceberg/silver.sql")

    with step(log, "customers"):
        customers = build_customers(read_bronze(spark, "postgres/customers", d))
        cmap = customer_master_map(customers)
        merge_into(spark, customers, "lake.silver.customers", ["customer_id"])
        merge_into(spark, cmap, "lake.silver.customer_map", ["customer_id"])

    with step(log, "products"):
        products = (read_bronze(spark, "postgres/products", d).alias("p")
            .join(F.broadcast(read_bronze(spark, "postgres/categories", d).alias("c")), "category_id", "left")
            .select("product_id", F.col("p.name").alias("name"), F.col("c.name").alias("category"), "price"))
        merge_into(spark, products, "lake.silver.products", ["product_id"])

    with step(log, "orders"):
        raw_orders = read_bronze(spark, "postgres/orders", d)
        orders = build_orders(raw_orders, spark.table("lake.silver.customer_map"))
        n_raw, n = raw_orders.count(), orders.count()
        log.info(f"Rows extracted: {n_raw}, after processing: {n}")
        if n != n_raw:
            raise RuntimeError("join с customer_map размножил или потерял строки")
        run_checks(spark, orders, "silver.orders", run_id,
                   schema={"order_id": "bigint", "customer_id": "bigint", "created_at": "timestamp"},
                   not_null=["order_id", "created_at", "status"], unique=["order_id"],
                   accepted={"status": STATUSES}, warn_only=["accepted"])
        merge_into(spark, orders, "lake.silver.orders", ["order_id"])

    with step(log, "order_items"):
        good, bad = build_order_items(read_bronze(spark, "postgres/order_items", d))
        bad.write.mode("overwrite").parquet(f"{CFG.quarantine}/order_items/_load_date={d}")
        log.info(f"Invalid records: {bad.count()}")
        merge_into(spark, good, "lake.silver.order_items", ["order_id", "line_no"])

    with step(log, "order_payments"):
        merge_into(spark, build_order_payments(read_bronze(spark, "postgres/payments", d)),
                   "lake.silver.order_payments", ["order_id"])

    if exists(spark, f"{CFG.bronze}/files/marketplace_orders/_load_date={d}"):
        with step(log, "marketplace"):
            raw_mp = read_bronze(spark, "files/marketplace_orders", d).cache()
            merge_into(spark, mp_orders(raw_mp), "lake.silver.mp_orders", ["order_id"])
            merge_into(spark, mp_order_items(raw_mp), "lake.silver.mp_order_items", ["order_id", "line_no"])
            raw_mp.unpersist()

    if exists(spark, f"{CFG.bronze}/files/partner_sales/_load_date={d}"):
        with step(log, "partner_sales"):
            good, _ = parse_partner_sales(read_bronze(spark, "files/partner_sales", d))
            good.writeTo("lake.silver.partner_sales").overwritePartitions()   # нет естественного ключа строки


if __name__ == "__main__":
    run_job("bronze_to_silver", main)
