from pyspark.testing import assertDataFrameEqual
from shopkz.transforms.dedup import latest_by_key, customer_master_map


def test_latest_by_key_keeps_newest(spark):
    df = spark.createDataFrame([(1, "new", 1), (1, "paid", 2), (2, "new", 1)], "id INT, status STRING, v INT")
    expected = spark.createDataFrame([(1, "paid", 2), (2, "new", 1)], "id INT, status STRING, v INT")
    assertDataFrameEqual(latest_by_key(df, ["id"], "v"), expected)


def test_master_map_merges_same_email(spark):
    c = spark.createDataFrame(
        [(10, "a@x.kz", "2026-01-01"), (20, "a@x.kz", "2026-02-01"), (30, None, "2026-01-01")],
        "customer_id LONG, email STRING, created_at STRING")
    expected = spark.createDataFrame([(10, 10), (20, 10), (30, 30)], "customer_id LONG, master_customer_id LONG")
    assertDataFrameEqual(customer_master_map(c), expected)
