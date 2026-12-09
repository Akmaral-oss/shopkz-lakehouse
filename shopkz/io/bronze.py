from pyspark.sql import DataFrame, SparkSession, functions as F
from shopkz.config import CFG


def write_bronze(df: DataFrame, name: str, run_date: str, run_id: str, files: int = 4) -> str:
    """Данные как есть + метаданные загрузки. Перезапуск за тот же день заменяет только его папку."""
    path = f"{CFG.bronze}/{name}"
    (df.withColumns({
            "_ingested_at": F.current_timestamp(),
            "_run_id": F.lit(run_id),
            "_load_date": F.lit(run_date).cast("date"),
        })
       .repartition(files)
       .write.mode("overwrite")                 # + partitionOverwriteMode=dynamic
       .partitionBy("_load_date")
       .option("compression", "zstd")
       .parquet(path))
    return path


def read_bronze(spark: SparkSession, name: str, run_date: str) -> DataFrame:
    return (spark.read.parquet(f"{CFG.bronze}/{name}")
            .filter(F.col("_load_date") == run_date)
            .drop("_ingested_at", "_run_id", "_load_date"))
