# Top K Products Real-Time Analytics System

A real-time streaming analytics system that tracks and displays the top K most viewed and ordered products using Kafka, Spark Structured Streaming, Redis, and Streamlit.

## Architecture

```
Producer → Kafka → Spark Consumer → Redis → Streamlit Dashboard
 (Events)  (Queue)  (Aggregation)   (Cache)  (Visualization)
```

## Components

### Infrastructure (Docker Compose)
- **Kafka** (KRaft mode) for event streaming
- **Spark Master & Worker** for distributed stream processing  
- **Redis** for fast in-memory result storage

### Applications
- **Producer** (`producer.py`) generates product view/order events
- **Consumer** (`consumer.py`) aggregates data using Spark Structured Streaming
- **Dashboard** (`dashboard.py`) displays real-time metrics with Streamlit

## Installation & Setup

### Prerequisites
- Docker and Docker Compose
- Python 3.12+
- 8GB RAM recommended

### Quick Start

#### 1. Start Infrastructure
```bash
./start_infra.sh start
```

This starts:
- Kafka on `localhost:9092`
- Spark Master UI on `http://localhost:8080`
- Spark Worker UI on `http://localhost:8081`
- Redis on `localhost:6379`

The `product-events` topic is automatically created with 3 partitions.

#### 2. Start Producer (Terminal 1)
```bash
./start_producer.sh
```

The producer generates events continuously:
- 50 unique product IDs (PROD-0001 to PROD-0050)
- Random actions: `view` or `order`
- Random quantity: 1-10 items
- Event frequency: Every 10ms

#### 3. Start Consumer (Terminal 2)
```bash
./start_consumer.sh
```

The consumer processes events:
- Reads from Kafka topic `product-events`
- Aggregates data in 10-minute windows
- Updates Redis every 30 seconds
- Tracks top 10 products per category

#### 4. Start Dashboard (Terminal 3)
```bash
./start_streamlit.sh
```

View the dashboard at: `http://localhost:8501`

The dashboard shows:
- Top 10 most viewed products
- Top 10 most ordered products
- Real-time metrics and charts
- Auto-refreshes every 2 seconds

## Configuration

### Producer Settings
Edit `producer.py` to modify:
- `NUM_UNIQUE_PRODUCTS = 50` (number of unique product IDs)
- `SLEEP_TIME_MS = 10` (delay between events in milliseconds)
- `PARTITION_COUNT = 3` (Kafka topic partitions)

### Consumer Settings
Edit `consumer.py` to modify:
- `WINDOW_DURATION = '10 minutes'` (aggregation window size)
- `TOP_K = 10` (number of top products to track)
- Processing trigger: Every 30 seconds

### Dashboard Settings
Edit `dashboard.py` to modify:
- `REFRESH_INTERVAL = 2` (auto-refresh interval in seconds)
- Port: `8501`

## Redis Keys

The system uses Redis Sorted Sets (ZSET) for efficient ranking:

| Key | Description |
|-----|-------------|
| `top_viewed_products` | Top 10 most viewed products with view counts |
| `top_ordered_products` | Top 10 most ordered products with order counts |

### Query Redis Directly
```bash
redis-cli

# Get top viewed products
> ZREVRANGE top_viewed_products 0 9 WITHSCORES

# Get top ordered products
> ZREVRANGE top_ordered_products 0 9 WITHSCORES
```

## Management Commands

| Command | Description |
|---------|-------------|
| `./start_infra.sh start` | Start all infrastructure services |
| `./start_infra.sh stop` | Stop all infrastructure services |
| `./start_infra.sh` | Show available commands |
| `./start_producer.sh` | Start event producer |
| `./start_consumer.sh` | Start Spark consumer |
| `./start_streamlit.sh` | Start dashboard |

## Dependencies

All dependencies are automatically installed by the startup scripts:

```txt
kafka-python-ng==2.2.2  (Python 3.12+ compatible)
pyspark==3.5.0
redis==5.0.1
streamlit==1.28.0
plotly==5.17.0
pandas==2.1.1
```

## Project Structure

```
top_10_products/
├── docker-compose.yml       # Infrastructure setup
├── producer.py              # Event generator
├── consumer.py              # Spark stream processor
├── dashboard.py             # Streamlit dashboard
├── requirements.txt         # Python dependencies
├── start_infra.sh          # Infrastructure management
├── start_producer.sh       # Producer launcher
├── start_consumer.sh       # Consumer launcher
├── start_streamlit.sh      # Dashboard launcher
├── spark-apps/             # Spark application code
├── spark-data/             # Checkpoints and state
│   └── checkpoints/
│       ├── viewed/
│       └── ordered/
└── README.md               # This file
```

## How It Works

### Data Flow
1. **Producer** sends events to Kafka every 10ms
2. **Kafka** stores events in the `product-events` topic (3 partitions)
3. **Spark Consumer** reads events and aggregates them in 10-minute windows
4. **Consumer** writes top 10 products to Redis every 30 seconds
5. **Dashboard** reads from Redis and updates every 2 seconds

### Window Aggregation
- Uses 10-minute tumbling windows (non-overlapping)
- Events are grouped by product_id and action type
- Counts are accumulated per window
- Top 10 products are selected based on count

### Partitioning
- Events are partitioned by `product_id` in Kafka
- Same product always goes to the same partition
- Enables scalable parallel processing

## Monitoring

### Check Service Status
```bash
docker-compose ps
```

### View Logs
```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f kafka
docker-compose logs -f spark-master
docker-compose logs -f redis
```

### Spark Web UIs
- Master: http://localhost:8080
- Worker: http://localhost:8081

### Verify Topic Creation
```bash
docker exec kafka-broker /opt/kafka/bin/kafka-topics.sh \
  --list --bootstrap-server localhost:9092
```

## Troubleshooting

### Restart Infrastructure
```bash
./start_infra.sh stop
./start_infra.sh start
```

### Check Redis Connection
```bash
redis-cli ping
# Should return: PONG
```

### Clear Checkpoints (if needed)
```bash
rm -rf spark-data/checkpoints/*
```

### Rebuild Virtual Environment
```bash
rm -rf venv
./start_producer.sh  # Will recreate venv
```

## Stopping Everything

```bash
# Stop infrastructure
./start_infra.sh stop

# Stop producer, consumer, dashboard
# Press Ctrl+C in their respective terminals
```

## Use Cases

- E-commerce analytics and trending products
- Real-time recommendation systems
- Inventory demand forecasting
- Marketing campaign effectiveness
- Customer behavior analysis

## Technical Features

- Tumbling windows for time-based aggregation
- Event partitioning for scalability
- Watermarking for late event handling (15 minutes)
- Checkpointing for fault tolerance and exactly-once semantics
- Sorted sets in Redis for efficient top-K retrieval

## System Requirements

- **CPU**: 4+ cores recommended
- **Memory**: 8GB+ RAM
- **Disk**: 5GB free space
- **Network**: Docker network access
- **OS**: macOS, Linux, or Windows with WSL2

## Performance

With default settings:
- **Producer**: 100 events/second
- **Consumer**: Processes batches every 30 seconds
- **Dashboard**: Updates every 2 seconds
- **Latency**: 30-60 seconds from event to visualization

## License

This project is for educational and demonstration purposes.

## Built With

- Python 3.12
- Apache Kafka 3.7.0
- Apache Spark 3.5.0
- Redis 7.2
- Streamlit 1.28.0
- Docker & Docker Compose
