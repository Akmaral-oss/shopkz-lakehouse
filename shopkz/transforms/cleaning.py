"""Функции очистки. Возвращают Column — их можно комбинировать в одном select и тестировать."""
from pyspark.sql import Column, functions as F

CITY_MAP = {"almaty": "Almaty", "алматы": "Almaty", "astana": "Astana", "астана": "Astana",
            "shymkent": "Shymkent", "шымкент": "Shymkent", "karaganda": "Karaganda",
            "aktobe": "Aktobe", "atyrau": "Atyrau"}


def _city_map() -> Column:          # Column создаём при вызове, а не при импорте модуля
    return F.create_map(*[F.lit(x) for kv in CITY_MAP.items() for x in kv])


def clean_name(c: str) -> Column:
    return F.initcap(F.regexp_replace(F.trim(F.col(c)), r"\s+", " "))


def clean_email(c: str) -> Column:
    e = F.lower(F.trim(F.col(c)))
    return F.when(e.rlike(r"^[^@\s]+@[^@\s]+\.[a-z]{2,}$"), e)          # невалидный → NULL


def clean_phone(c: str) -> Column:
    """Любой формат казахстанского мобильного → +7XXXXXXXXXX."""
    d = F.regexp_replace(F.col(c), r"\D", "")
    ten = (F.when((F.length(d) == 11) & d.rlike("^[78]"), F.substring(d, 2, 10))
            .when(F.length(d) == 10, d))
    return F.when(ten.rlike(r"^7\d{9}$"), F.concat(F.lit("+7"), ten))


def clean_city(c: str) -> Column:
    key = F.lower(F.trim(F.col(c)))
    return F.coalesce(F.element_at(_city_map(), key), F.initcap(F.trim(F.col(c))))


def to_local_date(ts: str, tz: str = "Asia/Almaty") -> Column:
    """timestamp в UTC → дата по местному времени (день продаж для бизнеса)."""
    return F.to_date(F.from_utc_timestamp(F.col(ts), tz))
