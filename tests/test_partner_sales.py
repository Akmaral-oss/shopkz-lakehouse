from decimal import Decimal
from shopkz.transforms.partner_sales import parse_partner_sales

COLS = ("chain STRING, store_code STRING, sale_date STRING, product_id STRING, qty STRING, "
        "revenue STRING, _corrupt_record STRING, _source_file STRING")


def test_parse_partner_sales_quarantine(spark):
    raw = spark.createDataFrame([
        ("Magnum ", "S001", "01.11.2026", "12", "5", "1234,50", None, "f.csv"),      # хорошая
        ("Magnum", "S001", "31.02.2026", "12", "5", "100,00", None, "f.csv"),        # нет такой даты
        ("Small", "S002", "not a date", "abc", "5", None, "Small;S002;not a date;abc;5", "f.csv"),
        ("Small", "S003", "01.11.2026", "7", "0", "10,00", None, "f.csv"),           # qty = 0
    ], COLS)
    good, bad = parse_partner_sales(raw)
    g = good.collect()
    assert len(g) == 1
    assert (g[0].chain, g[0].revenue, str(g[0].sale_date)) == ("Magnum", Decimal("1234.50"), "2026-11-01")
    reasons = sorted(r._error for r in bad.collect())
    assert len(reasons) == 3
    assert any("broken_row" in r for r in reasons)
    assert any(r == "bad_date" for r in reasons)
    assert any(r == "bad_qty" for r in reasons)
