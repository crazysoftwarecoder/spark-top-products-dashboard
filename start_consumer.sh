#!/bin/bash

# Script to bootstrap venv, install requirements, and start the Spark consumer

set -e  # Exit on error

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
cd "$SCRIPT_DIR"

echo "========================================="
echo "Starting Product Events Consumer (Spark)"
echo "========================================="

# Check if venv exists, create if not
if [ ! -d "venv" ]; then
    echo "Creating virtual environment..."
    python3 -m venv venv
    echo "✓ Virtual environment created"
else
    echo "✓ Virtual environment already exists"
fi

# Activate virtual environment
echo "Activating virtual environment..."
source venv/bin/activate

# Check if requirements are installed
echo "Checking dependencies..."
if ! python -c "import pyspark" 2>/dev/null || ! python -c "import redis" 2>/dev/null; then
    echo "Installing requirements..."
    pip install -q -r requirements.txt
    echo "✓ Requirements installed"
else
    echo "✓ Requirements already installed"
fi

# Create checkpoint directories if they don't exist
mkdir -p spark-data/checkpoints/viewed
mkdir -p spark-data/checkpoints/ordered
echo "✓ Checkpoint directories created"

# Set environment variables for connecting to Docker services
export KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
export REDIS_HOST="localhost"
export REDIS_PORT="6379"

# Start the consumer
echo ""
echo "========================================="
echo "Starting Spark Structured Streaming..."
echo "========================================="
echo ""
echo "Configuration:"
echo "  Kafka: ${KAFKA_BOOTSTRAP_SERVERS}"
echo "  Redis: ${REDIS_HOST}:${REDIS_PORT}"
echo ""
echo "Redis Keys:"
echo "  - top_viewed_products  (most viewed products)"
echo "  - top_ordered_products (most ordered products)"
echo ""
echo "Press Ctrl+C to stop..."
echo ""

# Run the consumer with spark-submit for proper Kafka integration
python consumer.py

