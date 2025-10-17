#!/bin/bash

# Script to bootstrap venv, install requirements, and start the Streamlit dashboard

set -e  # Exit on error

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
cd "$SCRIPT_DIR"

echo "========================================="
echo "Starting Streamlit Dashboard"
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
if ! python -c "import streamlit" 2>/dev/null; then
    echo "Installing requirements..."
    pip install -q -r requirements.txt
    echo "✓ Requirements installed"
else
    echo "✓ Requirements already installed"
fi

# Start Streamlit
echo ""
echo "========================================="
echo "Launching Streamlit Dashboard..."
echo "========================================="
echo ""
echo "Dashboard will be available at:"
echo "  → http://localhost:8501"
echo ""
echo "Press Ctrl+C to stop..."
echo ""

# Run Streamlit
streamlit run dashboard.py \
    --server.port 8501 \
    --server.address localhost \
    --server.headless true \
    --browser.gatherUsageStats false

