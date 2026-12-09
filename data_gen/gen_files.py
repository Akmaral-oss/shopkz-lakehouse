"""Шаг 2: CSV партнёров и JSON маркетплейса за ноябрь 2026 → ./_raw (потом s3 sync в бакет raw)."""
import json
import os
import random
from datetime import date, timedelta

random.seed(7)
CHAINS = ["Magnum", "Small", "Toimart", "Anvar", "Galmart"]

for d in range(30):
    day = date(2026, 11, 1) + timedelta(days=d)

    # CSV от сетей: ; как разделитель, дата dd.MM.yyyy, десятичная запятая
    path = f"_raw/partner_sales/{day}"
    os.makedirs(path, exist_ok=True)
    with open(f"{path}/sales.csv", "w", encoding="utf-8") as f:
        f.write("chain;store_code;sale_date;product_id;qty;revenue\n")
        for _ in range(5000):
            rev = f"{random.uniform(500, 50000):.2f}".replace(".", ",")
            f.write(f"{random.choice(CHAINS)};S{random.randint(1, 300):03d};{day:%d.%m.%Y};"
                    f"{random.randint(1, 500)};{random.randint(1, 40)};{rev}\n")
        f.write("Magnum;S001;31.02.2026;12;5;100,00\n")        # несуществующая дата
        f.write("Small;S002;not a date;abc;5\n")                # битая строка

    # JSON Lines с маркетплейса: вложенные структуры
    path = f"_raw/marketplace_api/{day}"
    os.makedirs(path, exist_ok=True)
    with open(f"{path}/orders.jsonl", "w", encoding="utf-8") as f:
        for i in range(3000):
            order = {
                "order_id": f"MP-{day:%Y%m%d}-{i}",
                "created_at": f"{day}T{random.randint(0, 23):02d}:{random.randint(0, 59):02d}:00+05:00",
                "customer": {"id": random.randint(1, 20000), "city": random.choice(["Almaty", "Astana", None])},
                "items": [{"product_id": random.randint(1, 500), "quantity": random.randint(1, 3),
                           "price": round(random.uniform(150, 9000), 2)}
                          for _ in range(random.randint(0, 4))],              # иногда пусто
                "delivery": {"type": random.choice(["courier", "pickup"]),
                             "cost": random.choice([0, 990, 1490])} if random.random() > 0.1 else None,
                "tags": random.sample(["promo", "first_order", "gift"], k=random.randint(0, 2)),
            }
            f.write(json.dumps(order, ensure_ascii=False) + "\n")

print("Готово: _raw/partner_sales и _raw/marketplace_api за 30 дней")
