import os
import random
import time
import uuid
import json
from datetime import datetime, timezone

from confluent_kafka import Producer
import redis

KAFKA_BROKER = os.getenv("KAFKA_BROKER")
REDIS_HOST = os.getenv("REDIS_HOST")
REDIS_PORT = os.getenv("REDIS_PORT")

PRODUCTS = [
    "Laptop",
    "Phone",
    "Headphones",
    "Keyboard",
    "Mouse",
    "Monitor"
]

PRICES = {
    "Laptop" : 100,
    "Phone" : 80,
    "Headphones" : 30,
    "Keyboard" : 30,
    "Mouse" : 10,
    "Monitor" : 40    
}

redis_client = redis.Redis(
    host=REDIS_HOST,
    port=int(REDIS_PORT),
    decode_responses=True
)

while True:
    try:
        if redis_client.exists("inventory"):  # or some dedicated init key
            print("Inventory initialized. Starting producer...")
            break

        print("Waiting for inventory initialization...")
    except Exception as e:
        print("Redis not ready:", e)

    time.sleep(2)

producer_config = {
    "bootstrap.servers": KAFKA_BROKER
}

producer = Producer(producer_config)
if producer is None:
    print("Failed to create producer")
    exit(1)

def generate_transaction():

    number_of_products = random.randint(1, 6)

    selected_products = random.sample(PRODUCTS, number_of_products)

    items = []
    total_amount = 0

    for product in selected_products:
        quantity = random.randint(1, 5)
        total_amount += PRICES[product] * quantity
        items.append({"product": product, "quantity": quantity})

    return {
        "event_type" : "order",
        "order_id" : str(uuid.uuid4()),
        "timestamp" : datetime.now(timezone.utc).isoformat(),
        "customer_id" : random.randint(100,999),
        "items" : items,
        "total_amount" : total_amount,
    }

def transaction_stream():
    while True:
        order = generate_transaction()
        val = json.dumps(order).encode("utf-8")

        producer.produce(
            topic = "approval_request",
            key = str(order["order_id"]),
            value = val
        )
        producer.poll(0)

        print(f"Produced transaction: {val.decode('utf-8')}")
        time.sleep(0.1)

try:
    transaction_stream()
except KeyboardInterrupt:
    print("Stopping producer...")
finally:
    producer.flush()