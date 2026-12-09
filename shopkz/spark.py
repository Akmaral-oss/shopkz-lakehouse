import pyspark
from pyspark.sql import SparkSession
from shopkz.config import CFG

SPARK_VER = pyspark.__version__                       # 4.0.1
SPARK_MINOR = ".".join(SPARK_VER.split(".")[:2])      # 4.0
HADOOP_VER = "3.4.1"     # = версия Hadoop внутри Spark; smoke_test печатает фактическую
ICEBERG_VER = "1.10.0"   # 1.10+ для Spark 4.0, 1.11+ для Spark 4.1

PACKAGES = [
    f"org.apache.hadoop:hadoop-aws:{HADOOP_VER}",
    "org.postgresql:postgresql:42.7.4",
    f"org.apache.iceberg:iceberg-spark-runtime-{SPARK_MINOR}_2.13:{ICEBERG_VER}",
    f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VER}",
    f"org.apache.spark:spark-sql-kafka-0-10_2.13:{SPARK_VER}",
]
CH_PACKAGES = [
    "com.clickhouse.spark:clickhouse-spark-runtime-4.0_2.13:0.10.0",
    "com.clickhouse:clickhouse-jdbc:0.9.5",
]


def get_spark(app: str, extra: dict | None = None) -> SparkSession:
    packages = PACKAGES + (CH_PACKAGES if CFG.ch_enabled else [])
    b = (SparkSession.builder.appName(app).master(CFG.master)
         .config("spark.jars.packages", ",".join(packages))
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", CFG.shuffle_partitions)
         .config("spark.sql.adaptive.enabled", "true")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         # S3 / MinIO
         .config("spark.hadoop.fs.s3a.endpoint", CFG.s3_endpoint)
         .config("spark.hadoop.fs.s3a.access.key", CFG.s3_key)
         .config("spark.hadoop.fs.s3a.secret.key", CFG.s3_secret)
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         # Iceberg: каталог lake
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.lake.type", "rest")
         .config("spark.sql.catalog.lake.uri", CFG.iceberg_uri)
         .config("spark.sql.catalog.lake.warehouse", "s3://warehouse/")
         .config("spark.sql.catalog.lake.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
         .config("spark.sql.catalog.lake.s3.endpoint", CFG.s3_endpoint)
         .config("spark.sql.catalog.lake.s3.path-style-access", "true")
         .config("spark.sql.catalog.lake.s3.access-key-id", CFG.s3_key)
         .config("spark.sql.catalog.lake.s3.secret-access-key", CFG.s3_secret)
         .config("spark.sql.catalog.lake.client.region", "us-east-1"))
    if CFG.ch_enabled:   # ClickHouse: каталог ch
        b = (b.config("spark.sql.catalog.ch", "com.clickhouse.spark.ClickHouseCatalog")
              .config("spark.sql.catalog.ch.host", CFG.ch_host)
              .config("spark.sql.catalog.ch.protocol", "http")
              .config("spark.sql.catalog.ch.http_port", "8123")
              .config("spark.sql.catalog.ch.user", CFG.ch_user)
              .config("spark.sql.catalog.ch.password", CFG.ch_password)
              .config("spark.sql.catalog.ch.database", "default"))
    for k, v in (extra or {}).items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
