import os
import json
import redis
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, count, sum as _sum, desc
)
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
KAFKA_TOPIC = 'product-events'
REDIS_HOST = os.getenv('REDIS_HOST', 'localhost')
REDIS_PORT = int(os.getenv('REDIS_PORT', 6379))

# Get checkpoint directory (use local path, not Docker path)
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
CHECKPOINT_DIR = os.path.join(SCRIPT_DIR, 'spark-data', 'checkpoints')

WINDOW_DURATION = '10 minutes'
SLIDE_DURATION = '10 minutes'  # Tumbling window (non-overlapping)
TOP_K = 10  # Number of top products to keep

# Redis keys
REDIS_KEY_TOP_VIEWED = 'top_viewed_products'
REDIS_KEY_TOP_ORDERED = 'top_ordered_products'

# Schema for product events
event_schema = StructType([
    StructField("product_id", StringType(), True),
    StructField("qty", IntegerType(), True),
    StructField("action", StringType(), True),
    StructField("timestamp", LongType(), True)
])


def write_to_redis(batch_df, batch_id, action_type, redis_key):
    """
    Write aggregated results to Redis as sorted set
    """
    if batch_df.count() == 0:
        print(f"Batch {batch_id} [{action_type}]: No data to write")
        return
    
    try:
        # Connect to Redis
        redis_client = redis.Redis(
            host=REDIS_HOST,
            port=REDIS_PORT,
            decode_responses=True
        )
        
        # Get top K products from the batch
        top_products = batch_df.limit(TOP_K).collect()
        
        if len(top_products) > 0:
            # Clear existing sorted set and add new data
            redis_client.delete(redis_key)
            
            # Add products to sorted set with their counts as scores
            for row in top_products:
                product_id = row['product_id']
                total_count = row['total_count']
                redis_client.zadd(redis_key, {product_id: total_count})
            
            print(f"Batch {batch_id} [{action_type}]: Updated Redis key '{redis_key}' with {len(top_products)} products")
            
            # Print top 5 for monitoring
            print(f"  Top 5 {action_type}:")
            for i, row in enumerate(top_products[:5], 1):
                print(f"    {i}. {row['product_id']}: {row['total_count']}")
        
        redis_client.close()
        
    except Exception as e:
        print(f"Error writing to Redis (batch {batch_id}, {action_type}): {e}")


def process_viewed_products(batch_df, batch_id):
    """Process and write viewed products to Redis"""
    write_to_redis(batch_df, batch_id, "VIEWED", REDIS_KEY_TOP_VIEWED)


def process_ordered_products(batch_df, batch_id):
    """Process and write ordered products to Redis"""
    write_to_redis(batch_df, batch_id, "ORDERED", REDIS_KEY_TOP_ORDERED)


def main():
    print("=" * 60)
    print("Starting Spark Structured Streaming Consumer")
    print("=" * 60)
    print(f"Kafka Bootstrap Servers: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Kafka Topic: {KAFKA_TOPIC}")
    print(f"Redis: {REDIS_HOST}:{REDIS_PORT}")
    print(f"Window Duration: {WINDOW_DURATION}")
    print(f"Top K Products: {TOP_K}")
    print(f"Checkpoint Directory: {CHECKPOINT_DIR}")
    print("=" * 60)
    print()
    
    # Create Spark session
    spark = SparkSession.builder \
        .appName("ProductEventsConsumer") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    # Read from Kafka
    df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .load()
    
    # Parse JSON and extract fields
    events_df = df.select(
        from_json(col("value").cast("string"), event_schema).alias("event")
    ).select("event.*")
    
    # Convert timestamp from milliseconds to timestamp type
    events_df = events_df.withColumn(
        "event_timestamp",
        (col("timestamp") / 1000).cast("timestamp")
    )
    
    # Create windowed aggregations for VIEWED products
    viewed_aggregated = events_df \
        .filter(col("action") == "view") \
        .withWatermark("event_timestamp", "15 minutes") \
        .groupBy(
            window(col("event_timestamp"), WINDOW_DURATION, SLIDE_DURATION),
            col("product_id")
        ) \
        .agg(
            count("*").alias("view_count"),
            _sum("qty").alias("total_qty")
        ) \
        .select(
            col("product_id"),
            col("view_count").alias("total_count"),
            col("window.end").alias("window_end")
        ) \
        .orderBy(desc("total_count"))
    
    # Create windowed aggregations for ORDERED products
    ordered_aggregated = events_df \
        .filter(col("action") == "order") \
        .withWatermark("event_timestamp", "15 minutes") \
        .groupBy(
            window(col("event_timestamp"), WINDOW_DURATION, SLIDE_DURATION),
            col("product_id")
        ) \
        .agg(
            count("*").alias("order_count"),
            _sum("qty").alias("total_qty")
        ) \
        .select(
            col("product_id"),
            col("order_count").alias("total_count"),
            col("window.end").alias("window_end")
        ) \
        .orderBy(desc("total_count"))
    
    # Write viewed products to Redis
    query_viewed = viewed_aggregated \
        .writeStream \
        .outputMode("complete") \
        .foreachBatch(process_viewed_products) \
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/viewed") \
        .trigger(processingTime='30 seconds') \
        .start()
    
    # Write ordered products to Redis
    query_ordered = ordered_aggregated \
        .writeStream \
        .outputMode("complete") \
        .foreachBatch(process_ordered_products) \
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/ordered") \
        .trigger(processingTime='30 seconds') \
        .start()
    
    print("Streaming queries started successfully!")
    print(f"Redis keys being updated:")
    print(f"  - {REDIS_KEY_TOP_VIEWED} (viewed products)")
    print(f"  - {REDIS_KEY_TOP_ORDERED} (ordered products)")
    print("\nPress Ctrl+C to stop...")
    print()
    
    # Wait for termination
    query_viewed.awaitTermination()
    query_ordered.awaitTermination()


if __name__ == "__main__":
    main()

