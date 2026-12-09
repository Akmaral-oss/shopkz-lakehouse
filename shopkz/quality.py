from dataclasses import dataclass
from pyspark.sql import DataFrame, SparkSession, functions as F


@dataclass
class Check:
    name: str
    failed_rows: int
    severity: str = "error"           # error → остановить пайплайн, warn → только записать


class DataQualityError(Exception):
    pass


def run_checks(spark: SparkSession, df: DataFrame, table: str, run_id: str, *,
               not_null=(), unique=None, accepted=None, positive=(), min_rows=1,
               schema: dict | None = None, warn_only=(), save: bool = True) -> list[Check]:
    checks = []
    if schema:                                                  # контракт схемы
        actual = dict(df.dtypes)
        diff = {c: (t, actual.get(c)) for c, t in schema.items() if actual.get(c) != t}
        checks.append(Check(f"schema {diff}" if diff else "schema", len(diff)))
    n = df.count()
    checks.append(Check("min_rows", int(n < min_rows)))
    # все счётчики — одним проходом по данным
    exprs = [F.sum(F.col(c).isNull().cast("int")).alias(f"not_null:{c}") for c in not_null]
    exprs += [F.sum((F.col(c) <= 0).cast("int")).alias(f"positive:{c}") for c in positive]
    exprs += [F.sum((~F.col(c).isin(*v)).cast("int")).alias(f"accepted:{c}") for c, v in (accepted or {}).items()]
    if exprs:
        row = df.agg(*exprs).first().asDict()
        checks += [Check(k, int(v or 0)) for k, v in row.items()]
    if unique:
        dups = df.groupBy(*unique).count().filter("count > 1").count()
        checks.append(Check(f"unique:{','.join(unique)}", dups))
    for c in checks:
        if any(c.name.startswith(w) for w in warn_only):
            c.severity = "warn"
    if save:
        _save(spark, checks, table, run_id)
    failed = [c for c in checks if c.failed_rows and c.severity == "error"]
    if failed:
        raise DataQualityError(f"{table}: " + "; ".join(f"{c.name}={c.failed_rows}" for c in failed))
    return checks


def _save(spark: SparkSession, checks: list[Check], table: str, run_id: str):
    """История проверок — для дашборда качества данных."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.meta")
    spark.sql("""CREATE TABLE IF NOT EXISTS lake.meta.dq_results (
                   table_name STRING, run_id STRING, check_name STRING, failed_rows BIGINT,
                   severity STRING, checked_at TIMESTAMP) USING iceberg""")
    rows = [(table, run_id, c.name, c.failed_rows, c.severity) for c in checks]
    (spark.createDataFrame(rows, "table_name STRING, run_id STRING, check_name STRING, failed_rows LONG, severity STRING")
          .withColumn("checked_at", F.current_timestamp())
          .writeTo("lake.meta.dq_results").append())
