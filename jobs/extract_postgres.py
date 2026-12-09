"""Шаг 4: PostgreSQL → Bronze (полный снимок за день).
python -m jobs.extract_postgres --run-date 2026-11-15 [--tables orders customers]"""
from shopkz.log import run_job, step
from shopkz.io.jdbc import Postgres
from shopkz.io.bronze import write_bronze

TABLES = {
    "categories":  dict(),
    "products":    dict(),
    "customers":   dict(partition_column="customer_id", num_partitions=4),
    "orders":      dict(partition_column="order_id", num_partitions=8),
    "order_items": dict(partition_column="order_id", num_partitions=8),
    "payments":    dict(partition_column="payment_id", num_partitions=4),
}


def main(spark, log, args):
    pg = Postgres(spark)
    for table, opts in TABLES.items():
        if args.tables and table not in args.tables:
            continue
        with step(log, f"extract {table}"):
            df = pg.read_table(f"public.{table}", **opts)
            path = write_bronze(df, f"postgres/{table}", args.run_date, args.run_id)
            n = spark.read.parquet(path).filter(f"_load_date = '{args.run_date}'").count()
            log.info(f"{table}: {n} rows → {path}")


if __name__ == "__main__":
    run_job("extract_postgres", main, {"--tables": dict(nargs="*")})
