"""Шаг 8: новые заказы + изменение старых + «опоздавшие» заказы.  python -m data_gen.simulate_day"""
import random
from datetime import datetime, timedelta, timezone

import psycopg2

conn = psycopg2.connect("dbname=shop user=shop password=shop host=127.0.0.1 port=15432")
cur = conn.cursor()
now = datetime.now(timezone.utc)
cur.execute("SELECT coalesce(max(order_id), 0) FROM orders")
next_id = cur.fetchone()[0] + 1

for i in range(2000):                                       # новые заказы
    created = now - timedelta(minutes=random.randint(0, 600))
    if i < 50:                                              # опоздавшие: созданы 2 дня назад, пришли сейчас
        created = now - timedelta(days=2)
    cur.execute("INSERT INTO orders VALUES (%s,%s,'new','web',%s,%s)",
                (next_id + i, random.randint(2, 20000), created, now))
    cur.execute("INSERT INTO order_items VALUES (%s,1,%s,%s,1000)",
                (next_id + i, random.randint(1, 500), random.randint(1, 4)))

cur.execute("""UPDATE orders SET status = 'delivered', updated_at = now()
               WHERE order_id IN (SELECT order_id FROM orders WHERE status = 'new' ORDER BY random() LIMIT 1000)""")
cur.execute("""UPDATE orders SET status = 'cancelled', updated_at = now()
               WHERE order_id IN (SELECT order_id FROM orders WHERE status ILIKE 'paid' ORDER BY random() LIMIT 300)""")
conn.commit()
conn.close()
print("simulated: 2000 new (50 late), 1000 delivered, 300 cancelled")
