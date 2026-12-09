from shopkz.transforms.cleaning import clean_phone, clean_email, clean_city, clean_name, to_local_date


def test_clean_phone_formats(spark):
    df = spark.createDataFrame([("+77011234567",), ("87011234567",), ("7011234567",),
                                ("+7 (701) 123-45-67",), ("123",), (None,)], "phone STRING")
    got = [r.p for r in df.select(clean_phone("phone").alias("p")).collect()]
    assert got == ["+77011234567"] * 4 + [None, None]


def test_clean_email(spark):
    df = spark.createDataFrame([(" Aigerim@Mail.KZ ",), ("not-an-email",), (None,)], "email STRING")
    assert [r.e for r in df.select(clean_email("email").alias("e")).collect()] == ["aigerim@mail.kz", None, None]


def test_clean_city_variants(spark):
    df = spark.createDataFrame([("almaty ",), ("Алматы",), ("Taraz",), (None,)], "city STRING")
    assert [r.c for r in df.select(clean_city("city").alias("c")).collect()] == ["Almaty", "Almaty", "Taraz", None]


def test_clean_name(spark):
    df = spark.createDataFrame([("  айгерим   нурланова ",)], "n STRING")
    assert df.select(clean_name("n").alias("n")).first().n == "Айгерим Нурланова"


def test_local_date_crosses_midnight(spark):
    df = spark.sql("SELECT TIMESTAMP '2026-11-29 19:30:00' AS ts")          # UTC
    assert str(df.select(to_local_date("ts").alias("d")).first().d) == "2026-11-30"
