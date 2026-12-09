"""Hadoop FileSystem API: одинаково работает для s3a://, hdfs:// и локальных путей."""
from pyspark.sql import SparkSession


def _fs(spark: SparkSession, path: str):
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(conf), p


def exists(spark: SparkSession, path: str) -> bool:
    fs, p = _fs(spark, path)
    return fs.exists(p)


def list_dir(spark: SparkSession, path: str) -> list[tuple[str, int]]:
    fs, p = _fs(spark, path)
    return [(s.getPath().toString(), s.getLen()) for s in fs.listStatus(p)]


def delete(spark: SparkSession, path: str) -> bool:
    fs, p = _fs(spark, path)
    return fs.delete(p, True)
