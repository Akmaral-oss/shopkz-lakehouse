from pyspark.sql import DataFrame, SparkSession, functions as F

RAW_SCHEMA = ("chain STRING, store_code STRING, sale_date STRING, product_id STRING, "
              "qty STRING, revenue STRING, _corrupt_record STRING")


def read_partner_csv(spark: SparkSession, path: str) -> DataFrame:
    """Все колонки как string: типизация и проверки — отдельно, через try_cast."""
    return (spark.read
        .option("header", True).option("sep", ";").option("encoding", "UTF-8")
        .option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt_record")
        .option("pathGlobFilter", "*.csv").option("recursiveFileLookup", True)
        .schema(RAW_SCHEMA)
        .csv(path)
        .withColumn("_source_file", F.col("_metadata.file_path")))


def parse_partner_sales(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Типизация + проверки. Возвращает (good, bad); у bad причина в колонке _error."""
    typed = raw.withColumns({
        "sale_date_t": F.to_date(F.expr("try_to_timestamp(sale_date, 'dd.MM.yyyy')")),
        "product_id_t": F.expr("try_cast(product_id AS INT)"),
        "qty_t": F.expr("try_cast(qty AS INT)"),
        "revenue_t": F.expr("try_cast(replace(revenue, ',', '.') AS DECIMAL(14,2))"),
    })
    reason = F.concat_ws("; ",
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("broken_row")),
        F.when(F.col("sale_date_t").isNull(), F.lit("bad_date")),
        F.when(F.col("product_id_t").isNull(), F.lit("bad_product_id")),
        F.when(F.col("qty_t").isNull() | (F.col("qty_t") <= 0), F.lit("bad_qty")),
        F.when(F.col("revenue_t").isNull() | (F.col("revenue_t") < 0), F.lit("bad_revenue")),
    )
    checked = typed.withColumn("_error", reason)
    good = (checked.filter(F.col("_error") == "")
            .select(F.trim("chain").alias("chain"), "store_code",
                    F.col("sale_date_t").alias("sale_date"), F.col("product_id_t").alias("product_id"),
                    F.col("qty_t").alias("qty"), F.col("revenue_t").alias("revenue"), "_source_file"))
    bad = checked.filter(F.col("_error") != "")
    return good, bad
