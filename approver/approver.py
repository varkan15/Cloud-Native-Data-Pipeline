import os

from confluent_kafka import Producer, Consumer, KafkaError
import json
import redis
from datetime import datetime, UTC

KAFKA_BROKER = os.getenv("KAFKA_BROKER")
REDIS_HOST = os.getenv("REDIS_HOST")
REDIS_PORT = os.getenv("REDIS_PORT")

redis_client = redis.Redis(
    host=REDIS_HOST,
    port=int(REDIS_PORT),
    decode_responses=True
)

lua_script = """
local n = tonumber(ARGV[1])

-- Check if all products have sufficient stock
for i = 1, n do
    local product = KEYS[i]
    local required = tonumber(ARGV[i + 1])

    local stock = tonumber(redis.call('HGET', 'inventory', product) or '0')

    if stock < required then
        return 0
    end
end

-- Decrement stock for all products
for i = 1, n do
    local product = KEYS[i]
    local required = tonumber(ARGV[i + 1])

    redis.call('HINCRBY', 'inventory', product, -required)
end

return 1 
"""


producer_config = {
    "bootstrap.servers": KAFKA_BROKER
}

consumer_config = {
    "bootstrap.servers": KAFKA_BROKER,
    "group.id": "approval-group",
    "auto.offset.reset": "earliest"  
}

producer = Producer(producer_config)
consumer = Consumer(consumer_config)

consumer.subscribe(["approval_request"])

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

    message = json.loads(msg.value().decode('utf-8'))

    #here we check the inventory for each item in the order
    keys = []
    args = [str(len(message["items"]))]

    for item in message["items"]:
        keys.append(item["product"])
        args.append(str(item["quantity"]))
    
    approved = redis_client.eval(
        lua_script,
        len(keys),
        *keys,
        *args
    )


    #this section only happens if the check is succesful, so this section
    #will be part of a conditional statement that checks if the order is approved or not
    if not approved:
        print(f"Order {message['order_id']} rejected due to insufficient inventory")
        continue

    expires_at = datetime.now(UTC).timestamp() + 120
    message["expires_at"] = expires_at

    order_json = json.dumps(message)

    redis_client.hset(
        "pending_orders",
        message["order_id"],
        order_json
    )

    redis_client.zadd(
        "pending_order_expiry",
        {
            message["order_id"]: expires_at
        }
    )

    val = order_json.encode('utf-8')

    producer.produce(
        topic = "payment_request",
        key = str(message["order_id"]),
        value = val
    )

    producer.poll(0)

    print("message approved and sent to Kafka topic 'payment_request':", message)
