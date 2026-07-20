import time

import redis
redis_client = redis.Redis(host='localhost', port=30379, decode_responses=True)

redis_client.delete('inventory')
redis_client.hset("inventory", mapping = {
    "Laptop" : 10000,
    "Phone" : 10000,
    "Headphones" : 10000,
    "Keyboard" : 10000,
    "Mouse" : 10000,
    "Monitor" : 10000
})

print("Inventory setup completed successfully.")

while True:
    inventory = redis_client.hgetall("inventory")

    for product, quantity in inventory.items():
        quantity = int(quantity)

        if quantity < 2000:
            redis_client.hset(
                "inventory",
                product,
                10000
            )

            print(
                f"Restocked {product} "
                f"from {quantity} to 10000"
            )

    time.sleep(15)