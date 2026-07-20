import json
import os
import random
import threading
import time
from unittest import result
import redis

from confluent_kafka import Producer, Consumer, KafkaError

KAFKA_BROKER = os.getenv("KAFKA_BROKER")
REDIS_HOST = os.getenv("REDIS_HOST")
REDIS_PORT = os.getenv("REDIS_PORT")
# =========================
# Redis
# =========================
expiration_lua = """
local order_id = ARGV[1]
local n = tonumber(ARGV[2])

--Order already fulfilled or expired
if redis.call(
    'HEXISTS',
    'pending_orders',
    order_id
) == 0 then
    return 0
end


-- Restock inventory
for i = 1, n do
    local product = ARGV[2 * i + 1]
    local quantity = tonumber(ARGV[2 * i + 2])

    redis.call(
        'HINCRBY',
        'inventory',
        product,
        quantity
    )
end

-- Remove the order from Redis
redis.call(
    'HDEL',
    'pending_orders',
    order_id
)

redis.call(
    'ZREM',
    'pending_order_expiry',
    order_id
)

return 1
"""

order_fulfillment_lua = """
local order_id = ARGV[1]

if redis.call(
    'HEXISTS',
    'pending_orders',
    order_id
) == 0 then
    return nil
end

local order_json = redis.call(
    'HGET',
    'pending_orders',
    order_id
)

redis.call(
    'HDEL',
    'pending_orders',
    order_id
)

redis.call(
    'ZREM',
    'pending_order_expiry',
    order_id
)

return order_json

"""

redis_client = redis.Redis(
    host=REDIS_HOST,
    port=int(REDIS_PORT),
    decode_responses=True
)

# =========================
# Kafka
# =========================
producer_config = {
    "bootstrap.servers": KAFKA_BROKER
}

consumer_config = {
    "bootstrap.servers": KAFKA_BROKER,
    "group.id": "payment-group",
    "auto.offset.reset": "earliest"
}

producer = Producer(producer_config)
consumer = Consumer(consumer_config)

consumer.subscribe(["payment_request"])


# =========================
# Payment Completion
# =======================def complete_payment(order_id, delay):
def complete_payment(order_id, delay):
    time.sleep(delay)

    order_json = redis_client.eval(
        order_fulfillment_lua,
        0,
        order_id
    )

    if order_json is None:
        return

    producer.produce(
        topic="paid_orders",
        key=order_id,
        value=order_json.encode("utf-8")
    )

    producer.poll(0)

    print(
        f"Payment completed for {order_id}"
    )


# =========================
# Expiration Worker
# =========================
def expiration_worker():

    while True:

        print("starting expiration worker")

        now = time.time()

        expired_orders = redis_client.zrangebyscore(
            "pending_order_expiry",
            0,
            now
        )

        for order_id in expired_orders:

            order_json = redis_client.hget(
                "pending_orders",
                order_id
            )

            # Already paid
            if order_json is None:
                continue

            order = json.loads(order_json)

            args = [
                order_id,
                str(len(order["items"]))
            ]

            for item in order["items"]:
                args.append(item["product"])
                args.append(str(item["quantity"]))

            result = redis_client.eval(
                expiration_lua,
                0,
                *args
            )

            if result == 1:
                print(
                    f"Order {order_id} expired "
                    f"and inventory restored."
                )

        time.sleep(15)

# =========================
# Start background cleaner
# =========================
threading.Thread(
    target=expiration_worker,
    daemon=True
).start()


# =========================
# Main Kafka loop
# =========================
while True:

    msg = consumer.poll(1.0)

    if msg is None:
        continue

    if msg.error():
        if msg.error().code() == KafkaError._PARTITION_EOF:
            continue
        else:
            print(msg.error())
            break
    
    order = json.loads(
        msg.value().decode("utf-8")
    )

    order_id = order["order_id"]

    # ---------------------
    # Decide payment outcome
    # ---------------------
    r = random.random()

    # 50% immediate payment
    if r < 0.50:
        print(
            f"Customer immediately paid for "
            f"{order_id}"
        )
        delay = 0

    # 25% delayed payment
    elif r < 0.75:
        delay = random.choice([5, 10])
        print(
            f"Customer paid after {delay} seconds for "
            f"{order_id}"
        )

    # 10% never pays
    else:
        print(
            f"Customer never paid for "
            f"{order_id}"
        )
        continue

    threading.Thread(
        target=complete_payment,
        args=(order_id, delay),
        daemon=True
    ).start()