"""Шаг 12: ежедневный DAG. Airflow в отдельном venv: pip install apache-airflow → airflow standalone,
затем положите этот файл в $AIRFLOW_HOME/dags и поправьте PROJECT."""
from datetime import datetime, timedelta

from airflow import DAG
try:
    from airflow.providers.standard.operators.bash import BashOperator   # Airflow 3
except ImportError:
    from airflow.operators.bash import BashOperator                      # Airflow 2

PROJECT = "/home/user/shopkz-lakehouse"


def spark_task(job: str, **kw) -> BashOperator:
    cmd = (f"cd {PROJECT} && source .venv/bin/activate && "                 # f-строка: подставляем job
           f"spark-submit --master local[4] --py-files dist/shopkz.zip jobs/{job}.py "
           "--run-date {{ ds }} "                                           # НЕ f-строка: шаблон Jinja
           "--run-id {{ run_id | replace(':', '_') | replace('+', '_') }}")
    return BashOperator(task_id=job, bash_command=cmd, **kw)


with DAG(
    dag_id="shopkz_daily",
    start_date=datetime(2026, 11, 1),
    schedule="0 2 * * *",
    catchup=True,                            # пропущенные дни → автоматический backfill
    max_active_runs=1,                       # дни строго по очереди (важно для watermark)
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["pyspark", "iceberg"],
) as dag:
    extract = spark_task("extract_postgres")
    files = spark_task("ingest_files")
    silver = spark_task("bronze_to_silver")
    gold = spark_task("silver_to_gold")
    ch = spark_task("load_clickhouse")
    maint = spark_task("maintenance", trigger_rule="all_done")

    [extract, files] >> silver >> gold >> ch >> maint
