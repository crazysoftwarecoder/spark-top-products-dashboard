#!/bin/bash

# Script to manage infrastructure (Kafka, Spark, Redis)

set -e

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
cd "$SCRIPT_DIR"

# Colors for output
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

show_usage() {
    echo ""
    echo "========================================="
    echo "  Infrastructure Management Script"
    echo "========================================="
    echo ""
    echo "Usage: ./start_infra.sh [COMMAND]"
    echo ""
    echo "Commands:"
    echo "  start    - Start all infrastructure services (Kafka, Spark, Redis)"
    echo "  stop     - Stop all infrastructure services"
    echo "  list     - Show available commands (this help)"
    echo ""
    echo "Examples:"
    echo "  ./start_infra.sh start"
    echo "  ./start_infra.sh stop"
    echo ""
}

start_infra() {
    echo -e "${BLUE}=========================================${NC}"
    echo -e "${BLUE}Starting Infrastructure Services${NC}"
    echo -e "${BLUE}=========================================${NC}"
    echo ""
    
    docker-compose up -d
    
    echo ""
    echo -e "${GREEN}✓ Infrastructure started successfully!${NC}"
    echo ""
    echo "Services running:"
    echo "  • Kafka Broker    : localhost:9092"
    echo "  • Spark Master    : http://localhost:8080"
    echo "  • Spark Worker    : http://localhost:8081"
    echo "  • Redis           : localhost:6379"
    echo ""
    echo "To view logs: docker-compose logs -f"
    echo "To check status: docker-compose ps"
}

stop_infra() {
    echo -e "${YELLOW}=========================================${NC}"
    echo -e "${YELLOW}Stopping Infrastructure Services${NC}"
    echo -e "${YELLOW}=========================================${NC}"
    echo ""
    
    docker-compose down
    
    echo ""
    echo -e "${GREEN}✓ Infrastructure stopped successfully!${NC}"
}

# Main script logic
case "${1:-}" in
    start)
        start_infra
        ;;
    stop)
        stop_infra
        ;;
    list|help|--help|-h|"")
        show_usage
        ;;
    *)
        echo "Error: Unknown command '${1}'"
        show_usage
        exit 1
        ;;
esac

