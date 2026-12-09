import argparse
import logging
import sys
import time
import uuid
from contextlib import contextmanager


def get_logger(name: str, run_id: str) -> logging.LoggerAdapter:
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s [%(name)s run=%(run_id)s] %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    return logging.LoggerAdapter(logging.getLogger(name), {"run_id": run_id})


@contextmanager
def step(log, name: str):
    t = time.time()
    log.info(f"▶ {name}")
    try:
        yield
    finally:
        log.info(f"■ {name}: {time.time() - t:.1f}s")


def run_job(name: str, main, extra_args=None):
    """Точка входа для всех batch-джобов: аргументы, run_id, логи, код выхода."""
    p = argparse.ArgumentParser(name)
    p.add_argument("--run-date", required=True)
    p.add_argument("--run-id", default=str(uuid.uuid4())[:8])
    for a, kw in (extra_args or {}).items():
        p.add_argument(a, **kw)
    args = p.parse_args()
    log = get_logger(name, args.run_id)
    log.info(f"Pipeline started, run_date={args.run_date}")
    from shopkz.spark import get_spark
    spark = get_spark(name)
    spark.sparkContext.setJobGroup(args.run_id, name)
    try:
        main(spark, log, args)
        log.info("Pipeline completed")
    except Exception:
        log.exception("Pipeline FAILED")
        sys.exit(1)
    finally:
        spark.stop()
