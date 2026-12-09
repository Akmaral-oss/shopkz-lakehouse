"""Шаг 5: CSV партнёров и JSON маркетплейса → Bronze + карантин.
python -m jobs.ingest_files --run-date 2026-11-15"""
from pyspark.sql import functions as F
from shopkz.config import CFG
from shopkz.log import run_job, step
from shopkz.io.bronze import write_bronze
from shopkz.io.fs import exists
from shopkz.transforms.partner_sales import read_partner_csv, parse_partner_sales
from shopkz.transforms.marketplace import read_marketplace

MAX_BAD_SHARE = 0.05


def main(spark, log, args):
    d = args.run_date

    sales_path = f"{CFG.raw}/partner_sales/{d}/"
    if exists(spark, sales_path):
        with step(log, "partner_sales"):
            raw = read_partner_csv(spark, sales_path).cache()     # cache: иначе фильтр по _corrupt_record запрещён
            write_bronze(raw, "files/partner_sales", d, args.run_id, files=1)
            _, bad = parse_partner_sales(raw)
            (bad.withColumn("_load_date", F.lit(d).cast("date"))
                .write.mode("overwrite").partitionBy("_load_date")
                .json(f"{CFG.quarantine}/partner_sales"))
            total, n_bad = raw.count(), bad.count()
            log.info(f"partner_sales: total={total}, quarantined={n_bad} ({n_bad / max(total, 1):.2%})")
            raw.unpersist()
            if n_bad / max(total, 1) > MAX_BAD_SHARE:
                raise RuntimeError(f"Более {MAX_BAD_SHARE:.0%} битых строк — останавливаем загрузку")
    else:
        log.warning(f"Нет файлов {sales_path} — пропускаю")

    mp_path = f"{CFG.raw}/marketplace_api/{d}/"
    if exists(spark, mp_path):
        with step(log, "marketplace_orders"):
            mp = read_marketplace(spark, mp_path)
            write_bronze(mp, "files/marketplace_orders", d, args.run_id, files=1)
    else:
        log.warning(f"Нет файлов {mp_path} — пропускаю")


if __name__ == "__main__":
    run_job("ingest_files", main)
