"""Шаг 13: события заказов в Kafka — с опозданиями и дублями.  python -m data_gen.produce_events
Перед первым запуском:
  docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --topic order_events --partitions 3
"""
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

p = KafkaProducer(bootstrap_servers="localhost:9092", key_serializer=str.encode,
                  value_serializer=lambda v: json.dumps(v).encode())
sent = 0
while True:
    order_id = random.randint(10**6, 10**7)
    ts = datetime.now(timezone.utc) - timedelta(minutes=random.choice([0] * 19 + [7]))   # 5% опаздывают
    e = {"event_id": str(uuid.uuid4()), "order_id": order_id,
         "type": random.choice(["created", "created", "paid", "cancelled"]),
         "product_id": random.randint(1, 500), "amount": round(random.uniform(500, 20000), 2),
         "event_time": ts.isoformat()}
    p.send("order_events", key=str(order_id), value=e)
    if random.random() < 0.02:
        p.send("order_events", key=str(order_id), value=e)                                # дубль
    sent += 1
    if sent % 1000 == 0:
        print(f"sent {sent}")
    time.sleep(0.02)
