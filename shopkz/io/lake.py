from pyspark.sql import DataFrame, SparkSession


def run_sql_file(spark: SparkSession, path: str):
    """Выполнить SQL-файл: команды через ';', строки-комментарии '--' пропускаются."""
    with open(path, encoding="utf-8") as f:
        text = f.read()
    for stmt in text.split(";"):
        lines = [l for l in stmt.splitlines() if not l.strip().startswith("--")]
        if "".join(lines).strip():
            spark.sql("\n".join(lines))


def merge_into(spark: SparkSession, df: DataFrame, table: str, keys: list[str], delete_missing: bool = False):
    """Идемпотентная запись: повторный запуск с теми же данными ничего не меняет."""
    view = f"_src_{table.replace('.', '_')}"
    df.createOrReplaceTempView(view)
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    sql = (f"MERGE INTO {table} t USING {view} s ON {on} "
           f"WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
    if delete_missing:
        sql += " WHEN NOT MATCHED BY SOURCE THEN DELETE"
    spark.sql(sql)
