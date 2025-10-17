import json
import random
import time
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import signal
import sys

# Configuration
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9092']
TOPIC_NAME = 'product-events'
NUM_UNIQUE_PRODUCTS = 50
SLEEP_TIME_MS = 10
PARTITION_COUNT = 3
# Note: Using replication factor of 1 since we have a single broker
REPLICATION_FACTOR = 1

# Generate product IDs pool
PRODUCT_IDS = [f"PROD-{i:04d}" for i in range(1, NUM_UNIQUE_PRODUCTS + 1)]
ACTIONS = ['view', 'order']

# Flag for graceful shutdown
running = True


def signal_handler(sig, frame):
    """Handle Ctrl+C gracefully"""
    global running
    print("\n\nShutting down producer gracefully...")
    running = False


def create_topic_if_not_exists():
    """Create Kafka topic with specified partitions and replication factor"""
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            client_id='product-event-admin'
        )
        
        topic = NewTopic(
            name=TOPIC_NAME,
            num_partitions=PARTITION_COUNT,
            replication_factor=REPLICATION_FACTOR
        )
        
        admin_client.create_topics(new_topics=[topic], timeout_ms=0, validate_only=True)
        print(f"Topic '{TOPIC_NAME}' created successfully with {PARTITION_COUNT} partitions")
        admin_client.close()
    except TopicAlreadyExistsError:
        print(f"Topic '{TOPIC_NAME}' already exists")
    except Exception as e:
        print(f"Error creating topic: {e}")


def generate_event():
    """Generate a random product event"""
    product_id = random.choice(PRODUCT_IDS)
    qty = random.randint(1, 10)
    action = random.choice(ACTIONS)
    
    return {
        'product_id': product_id,
        'qty': qty,
        'action': action,
        'timestamp': int(time.time() * 1000)  # milliseconds
    }


def main():
    global running
    
    # Register signal handler for graceful shutdown
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    print("Starting Kafka Producer for Product Events...")
    print(f"Bootstrap servers: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Topic: {TOPIC_NAME}")
    print(f"Product IDs pool: {NUM_UNIQUE_PRODUCTS}")
    print(f"Event generation interval: {SLEEP_TIME_MS}ms")
    print("\nPress Ctrl+C to stop...\n")
    
    # Create topic if it doesn't exist
    create_topic_if_not_exists()
    
    # Wait a bit for topic to be ready
    time.sleep(2)
    
    # Initialize Kafka producer
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: k.encode('utf-8') if k else None,
        acks='all',  # Wait for all in-sync replicas to acknowledge
        retries=3
    )
    
    event_count = 0
    
    try:
        while running:
            # Generate event
            event = generate_event()
            product_id = event['product_id']
            
            # Send to Kafka with product_id as partition key
            future = producer.send(
                TOPIC_NAME,
                key=product_id,  # Partition by product_id
                value=event
            )
            
            event_count += 1
            
            # Print every 100 events to avoid flooding console
            if event_count % 100 == 0:
                print(f"Sent {event_count} events... Latest: {event}")
            
            # Sleep for specified time
            time.sleep(SLEEP_TIME_MS / 1000.0)
            
    except Exception as e:
        print(f"\nError occurred: {e}")
    finally:
        # Flush and close producer
        print(f"\nFlushing remaining messages...")
        producer.flush()
        producer.close()
        print(f"Producer stopped. Total events sent: {event_count}")


if __name__ == "__main__":
    main()

