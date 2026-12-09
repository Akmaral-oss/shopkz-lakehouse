"""Шаг 12: обслуживание Iceberg.  python -m jobs.maintenance --run-date 2026-11-15"""
from datetime import datetime, timedelta, timezone
from shopkz.log import run_job, step

TABLES = ["silver.orders", "silver.order_items", "silver.customers", "silver.mp_orders",
          "gold.fact_order_lines_p"]


def main(spark, log, args):
    cutoff = (datetime.now(timezone.utc) - timedelta(days=7)).strftime("%Y-%m-%d %H:%M:%S")
    for t in TABLES:
        if not spark.catalog.tableExists(f"lake.{t}"):
            continue
        with step(log, f"maintain {t}"):
            spark.sql(f"CALL lake.system.rewrite_data_files(table => '{t}')").show()
            spark.sql(f"CALL lake.system.expire_snapshots(table => '{t}', "
                      f"older_than => TIMESTAMP '{cutoff}', retain_last => 5)").show()


if __name__ == "__main__":
    run_job("maintenance", main)
