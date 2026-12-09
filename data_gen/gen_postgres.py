"""Шаг 2: генератор PostgreSQL с заложенными проблемами.
python -m data_gen.gen_postgres --orders 200000"""
import argparse
import random
from datetime import datetime, timedelta, timezone

import psycopg2
from psycopg2.extras import execute_values
from faker import Faker

fake = Faker("ru_RU")
random.seed(42)
Faker.seed(42)
CITIES = ["Almaty", "Алматы", "almaty ", "Astana", "Астана", "Shymkent", "Шымкент",
          "Karaganda", "Aktobe", "Atyrau", None]
STATUSES = ["paid", "PAID", "Paid", "delivered", "cancelled", "new", "refunded"]
WHALE = 1                      # оптовый клиент с 30% заказов
START = datetime(2026, 1, 1, tzinfo=timezone.utc)
DSN = "dbname=shop user=shop password=shop host=127.0.0.1 port=15432"


def messy_phone():
    d = f"70{random.randint(0, 9)}{random.randint(1000000, 9999999)}"      # 70XXXXXXXX
    return random.choice([f"+7{d}", f"8{d}", d,
                          f"+7 ({d[:3]}) {d[3:6]}-{d[6:8]}-{d[8:]}", f"7{d}", None])


def main(n_orders: int, n_customers: int = 20000, n_products: int = 500):
    conn = psycopg2.connect(DSN)
    cur = conn.cursor()
    cur.execute("TRUNCATE payments, order_items, orders, customers, products, categories")

    cats = [(i, n) for i, n in enumerate(["Лапша", "Напитки", "Снеки", "Крупы", "Соусы", "Сладости",
                                          "Молочное", "Хлеб", "Консервы", "Чай", "Кофе", "Детское"], 1)]
    execute_values(cur, "INSERT INTO categories VALUES %s", cats)
    prods = [(i, random.randint(1, 12), f"Товар {i}", round(random.uniform(150, 9000), 2), START)
             for i in range(1, n_products + 1)]
    execute_values(cur, "INSERT INTO products VALUES %s", prods)

    customers = []
    for i in range(1, n_customers + 1):
        name = fake.name()
        name = random.choice([name, name.upper(), f"  {name.lower()} "])
        email = fake.email()
        email = random.choice([email, email.upper(), f" {email} "])
        ts = START + timedelta(days=random.randint(0, 300))
        customers.append((i, name, email, messy_phone(), random.choice(CITIES), ts, ts))
    # 2% дублей: тот же человек зарегистрировался повторно с другим id
    for j in range(n_customers // 50):
        src = random.choice(customers)
        ts = src[5] + timedelta(days=random.randint(1, 30))
        customers.append((n_customers + j + 1, src[1], src[2].strip().lower(), messy_phone(), src[4], ts, ts))
    execute_values(cur, "INSERT INTO customers VALUES %s", customers)
    max_cust = len(customers)

    orders, items, payments, pay_id = [], [], [], 1

    def flush():
        for t, rows in (("orders", orders), ("order_items", items), ("payments", payments)):
            if rows:
                execute_values(cur, f"INSERT INTO {t} VALUES %s", rows)
                rows.clear()

    for oid in range(1, n_orders + 1):
        r = random.random()
        cid = WHALE if r < 0.30 else (max_cust + random.randint(1, 500) if r < 0.31   # 1% сирот
                                      else random.randint(2, max_cust))
        created = START + timedelta(seconds=random.randint(0, 330 * 86400))
        status = random.choice(STATUSES)
        orders.append((oid, cid, status, random.choice(["web", "app", "b2b"]), created, created))
        total = 0
        for line in range(1, random.randint(1, 5) + 1):
            pid = random.randint(1, n_products)
            qty = random.choice([0, -1]) if random.random() < 0.02 else random.randint(1, 6)
            price = prods[pid - 1][3]
            items.append((oid, line, pid, qty, price))
            total += max(qty, 0) * price
        if status.lower() in ("paid", "delivered", "refunded"):
            if random.random() < 0.15:                              # оплата двумя частями
                half = round(total / 2, 2)
                payments.append((pay_id, oid, half, "card", created))
                payments.append((pay_id + 1, oid, round(total - half, 2), "kaspi", created))
                pay_id += 2
            else:
                payments.append((pay_id, oid, round(total, 2), random.choice(["card", "kaspi", "cash"]), created))
                pay_id += 1
        if oid % 50000 == 0:
            flush()
    flush()
    conn.commit()
    conn.close()
    print(f"customers={max_cust}, orders={n_orders}")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--orders", type=int, default=200_000)
    main(p.parse_args().orders)
