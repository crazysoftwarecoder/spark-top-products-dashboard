#!/bin/bash

# Script to bootstrap venv, install requirements, and start the producer

set -e  # Exit on error

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
cd "$SCRIPT_DIR"

echo "========================================="
echo "Starting Product Event Producer"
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
if ! python -c "import kafka" 2>/dev/null; then
    echo "Installing requirements..."
    pip install -r requirements.txt
    echo "✓ Requirements installed"
else
    echo "✓ Requirements already installed"
fi

# Start the producer
echo ""
echo "========================================="
echo "Starting producer.py..."
echo "========================================="
python producer.py

