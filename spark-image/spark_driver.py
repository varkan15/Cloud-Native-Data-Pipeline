from os import truncate
import os
import redis
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

#from config.prices import PRODUCTS, PRICES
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

r = redis.Redis(host=REDIS_HOST, port=int(REDIS_PORT), db=0)


try:
    r.ping()
    print("✅ Connected to Redis successfully")
except Exception as e:
    print("❌ Failed to connect to Redis:", e)

_redis_pool = None

def get_redis():
    global _redis_pool
    if _redis_pool is None:
        _redis_pool = redis.ConnectionPool(host=REDIS_HOST, port=int(REDIS_PORT), db=0)
    return redis.Redis(connection_pool=_redis_pool)

def write_to_product(df, epoch_id):
    def write_partition(rows):

        partition_redis = get_redis()
        pipe = partition_redis.pipeline()
        count = 0
        for row in rows:
            ts = int(row['window']['start'].timestamp() * 1000)
            product = row['product']
            revenue = float(row['revenue'])

            pipe.execute_command(
                "TS.ADD",
                product,
                ts,
                revenue,
                "ON_DUPLICATE", "LAST"
            )
            count += 1
        
        if count > 0:
            pipe.execute()
        print(f"Added {count} revenue data points to Redis for products.")
    df.foreachPartition(write_partition) 

def write_to_total(df, epoch_id):
    def write_partition(rows):
        partition_redis = get_redis()
        pipe = partition_redis.pipeline()
        count = 0
        for row in rows:
            ts = int(row['window']['start'].timestamp() * 1000)
            revenue = float(row['total_revenue'])

            pipe.execute_command(
                "TS.ADD",
                "revenue",
                ts,
                revenue,
                "ON_DUPLICATE", "LAST"
            )
            count += 1
        
        if count > 0:
            pipe.execute()
        print(f"Added {count} total revenue rows to Redis.")
    df.foreachPartition(write_partition)


@udf(FloatType())
def item_revenue(product, quantity):
    return float(price_map.value[product] * quantity)


spark = SparkSession.builder \
    .appName("Kafka Spark Integration") \
    .getOrCreate()

print("kafka connected successfully")


spark.sparkContext.setLogLevel("ERROR")
price_map = spark.sparkContext.broadcast(PRICES)

order_schema = StructType([
    StructField("event_type", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField(
        "items",
        ArrayType(
            StructType([
                StructField("product", StringType()),
                StructField("quantity", IntegerType())
            ])
        )
    ),
    StructField("total_amount", FloatType(), True),
])

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", "paid_orders") \
    .load()

orders = df.select(
    from_json(col("value").cast("string"), order_schema).alias("order")
).select("order.*")

orders = orders.withColumn(
    "timestamp", 
    to_timestamp(col("timestamp"))
).withWatermark(
    "timestamp",
    "1 seconds"
)

product_orders = orders.withColumn(
    "item",
    explode(col("items"))
).select(
    "timestamp",
    col("item.product").alias("product"),
    col("item.quantity").alias("quantity")
).withColumn(
    "revenue",
    item_revenue(col("product"), col("quantity"))
)

#per product revenue windowing
revenue_per_product = product_orders.groupBy(
    window(col("timestamp"), "3 seconds"),
    col("product")
).agg(
    sum("revenue").alias("revenue") 
)
 
#total revenue windowing
total_revenue = orders.groupBy(
    window(col("timestamp"), "3 seconds")
).agg(
    sum("total_amount").alias("total_revenue")
)

query = total_revenue.writeStream \
    .foreachBatch(write_to_total) \
    .outputMode("append") \
    .trigger(processingTime='5 second') \
    .option("checkpointLocation", "s3a://spark-checkpoints/job1") \
    .start()

query2 = revenue_per_product.writeStream \
    .foreachBatch(write_to_product) \
    .outputMode("append") \
    .trigger(processingTime='5 second') \
    .option("checkpointLocation", "s3a://spark-checkpoints/job2") \
    .start()


spark.streams.awaitAnyTermination()