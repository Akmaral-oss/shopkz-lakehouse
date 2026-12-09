from pyspark.sql import DataFrame, SparkSession
from shopkz.config import CFG


class Postgres:
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.base = {"url": CFG.pg_url, "user": CFG.pg_user, "password": CFG.pg_password,
                     "driver": "org.postgresql.Driver"}

    def query(self, sql: str) -> DataFrame:
        """Маленький запрос одним соединением (границы, справочники)."""
        return self.spark.read.format("jdbc").options(**self.base).option("query", sql).load()

    def read_table(self, table: str, *, where: str | None = None, partition_column: str | None = None,
                   num_partitions: int = 1, fetchsize: int = 10_000,
                   custom_schema: str | None = None) -> DataFrame:
        src = f"(SELECT * FROM {table}" + (f" WHERE {where}" if where else "") + ") t"
        r = (self.spark.read.format("jdbc").options(**self.base)
             .option("dbtable", src).option("fetchsize", fetchsize))
        if custom_schema:
            r = r.option("customSchema", custom_schema)
        if partition_column and num_partitions > 1:
            b = self.query(f"SELECT min({partition_column}) lo, max({partition_column}) hi FROM {src}").first()
            if b.lo is not None:
                r = (r.option("partitionColumn", partition_column)
                      .option("lowerBound", str(b.lo)).option("upperBound", str(b.hi))
                      .option("numPartitions", num_partitions))
        return r.load()

    def write(self, df: DataFrame, table: str, mode: str = "append", batchsize: int = 10_000):
        (df.write.format("jdbc").options(**self.base)
           .option("dbtable", table).option("batchsize", batchsize)
           .option("truncate", "true").mode(mode).save())

    def execute(self, sql: str):
        """DDL/DML в транзакции через драйвер на Driver (для MERGE/upsert)."""
        jvm = self.spark.sparkContext._jvm
        conn = jvm.java.sql.DriverManager.getConnection(CFG.pg_url, CFG.pg_user, CFG.pg_password)
        try:
            conn.setAutoCommit(False)
            conn.createStatement().execute(sql)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
