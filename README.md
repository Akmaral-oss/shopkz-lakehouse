# ShopKZ Lakehouse — пет-проект на PySpark

Аналитическая платформа интернет-магазина и дистрибьютора: PostgreSQL, CSV от сетей, JSON маркетплейса
и события Kafka → Bronze (Parquet в MinIO) → Silver/Gold (Iceberg) → ClickHouse. Весь пайплайн — PySpark 4.

Пошаговый гайд с объяснениями, лабораторными и вопросами — в документе «Пет-проект ShopKZ Lakehouse».

## Требования

- Linux / WSL2, Docker, Python 3.10+, Java 17
- ~8 ГБ RAM свободно, интернет при первом запуске (Spark скачает JAR-пакеты)
- AWS CLI (для `make data`) — или загрузите папку `_raw` в бакет `raw` через консоль MinIO

## Быстрый старт

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env

make up          # PostgreSQL, MinIO, Iceberg REST, ClickHouse, Kafka
make smoke       # проверка стенда (шаг 1) — сначала добейтесь, чтобы он прошёл
make data        # генерация данных (шаг 2)
make test        # unit-тесты, Docker не нужен
make run DATE=2026-11-15
```

Backfill файлов за ноябрь:

```bash
for d in $(seq -w 1 30); do python -m jobs.ingest_files --run-date 2026-11-$d; done
```

## Структура

| Папка | Что внутри |
| --- | --- |
| `shopkz/` | Переиспользуемый код: конфиг, SparkSession, IO, трансформации, DQ, watermark |
| `shopkz/transforms/` | Чистые функции DataFrame → DataFrame (их покрывают тесты) |
| `jobs/` | Точки входа: `python -m jobs.<name> --run-date YYYY-MM-DD` или `spark-submit` |
| `data_gen/` | Генераторы источников с заложенными проблемами |
| `labs/` | Лабораторные (шаги 3, 4, 6, 9, 10) — запускать по ячейкам `# %%` |
| `sql/` | DDL PostgreSQL, Iceberg (Silver), ClickHouse |
| `dags/` | Airflow DAG |
| `tests/` | pytest |

## Джобы

| Джоб | Шаг | Что делает |
| --- | --- | --- |
| `smoke_test` | 1 | Проверяет MinIO, Iceberg, PostgreSQL, ClickHouse |
| `extract_postgres` | 4 | 6 таблиц PostgreSQL → Bronze, параллельное JDBC-чтение |
| `ingest_files` | 5 | CSV и JSON → Bronze, битые строки → `quarantine` |
| `bronze_to_silver` | 6 | Очистка, дедупликация, DQ, MERGE в Iceberg |
| `silver_to_gold` | 7 | Факт + 5 витрин, сверка с платежами |
| `load_clickhouse` | 7 | Витрина `daily_sales` → ClickHouse |
| `incremental_orders` | 8 | Инкремент по `updated_at`, watermark, пересчёт затронутых дней |
| `maintenance` | 12 | `rewrite_data_files`, `expire_snapshots` |
| `stream_orders` | 13 | Kafka → Iceberg + минутные окна → ClickHouse (`--available-now` для Airflow) |

## Версии

PySpark 4.0.1 + Iceberg 1.10.0 + ClickHouse Spark connector 0.10.0.
Для PySpark 4.1: `ICEBERG_VER = "1.11.0"` в `shopkz/spark.py` и `CLICKHOUSE_ENABLED=false` в `.env`
(коннектор ClickHouse 0.10 поддерживает Spark до 4.0).
`smoke_test` печатает фактическую версию Hadoop — `HADOOP_VER` в `shopkz/spark.py` должен с ней совпадать.

## Что бы я сделала на проде иначе

- Инкремент по `updated_at` не видит удаления → CDC (Debezium → Kafka).
- Секреты в `.env` → Vault / Airflow Connections.
- `local[4]` → YARN или Kubernetes, JAR заранее в образе вместо `spark.jars.packages`.
