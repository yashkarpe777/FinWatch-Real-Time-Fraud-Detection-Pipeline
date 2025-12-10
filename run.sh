#!/bin/bash

# FinWatch Project Setup and Run Script
# This script sets up and runs the complete FinWatch fraud detection pipeline

set -e

echo "🚀 Starting FinWatch Project Setup..."

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Check if Docker is running
check_docker() {
    if ! docker info > /dev/null 2>&1; then
        print_error "Docker is not running. Please start Docker first."
        exit 1
    fi
    print_status "Docker is running ✓"
}

# Check if docker compose is available
check_docker_compose() {
    if ! docker compose version &> /dev/null; then
        print_error "docker compose is not available. Please ensure Docker is installed and running."
        exit 1
    fi
    print_status "docker compose is available ✓"
}

# Create necessary directories
setup_directories() {
    print_status "Creating necessary directories..."
    mkdir -p data/raw
    mkdir -p model/artifacts
    mkdir -p logs
    print_status "Directories created ✓"
}

# Install Python dependencies locally (for development)
install_dependencies() {
    print_status "Installing Python dependencies..."
    if [ -f "requirements.txt" ]; then
        pip install -r requirements.txt
    else
        print_warning "No requirements.txt found, installing core dependencies..."
        pip install pandas numpy scikit-learn lightgbm plotly streamlit sqlalchemy psycopg2-binary kafka-python pyspark prometheus_client shap
    fi
    print_status "Dependencies installed ✓"
}

# Train the initial model
train_model() {
    print_status "Training initial LightGBM model..."
    if [ -f "data/raw/transactions.csv" ]; then
        python model/train_model.py --dataset data/raw/transactions.csv --artifact-dir model/artifacts
        print_status "Model training completed ✓"
    else
        print_warning "No training data found. Skipping model training."
    fi
}

# Start the infrastructure with Docker Compose
start_infrastructure() {
    print_status "Starting infrastructure with Docker Compose..."
    cd Docker
    
    # Check if .env exists, copy from example if not
    if [ ! -f "../.env" ]; then
        print_warning "No .env file found, copying from .env.example..."
        cp ../.env.example ../.env
        print_status "Please review and update .env file with your configuration"
    fi
    
    # Start services with proper dependency management
    docker compose --env-file ../.env up --build -d
    
    # Wait for services to be healthy
    print_status "Waiting for services to be healthy..."
    docker compose ps
    
    cd ..
    print_status "Infrastructure started ✓"
}

# Wait for services to be ready
wait_for_services() {
    print_status "Waiting for services to be ready..."
    
    # Wait for PostgreSQL
    print_status "Waiting for PostgreSQL..."
    while ! docker exec finwatch-postgres pg_isready -U finwatch > /dev/null 2>&1; do
        sleep 2
    done
    print_status "PostgreSQL is ready ✓"
    
    # Wait for Kafka
    print_status "Waiting for Kafka..."
    while ! docker exec finwatch-kafka /opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list > /dev/null 2>&1; do
        sleep 2
    done
    print_status "Kafka is ready ✓"
    
    # Wait for Airflow
    print_status "Waiting for Airflow..."
    while ! curl -s http://localhost:8080/health > /dev/null 2>&1; do
        sleep 5
    done
    print_status "Airflow is ready ✓"
    
    print_status "All services are ready ✓"
}

# Generate sample transactions
generate_transactions() {
    print_status "Generating sample transactions..."
    python utils/generate_transactions.py --bootstrap-servers localhost:9094 --max-events 100 --fraud-rate 0.05 &
    GENERATOR_PID=$!
    print_status "Transaction generator started (PID: $GENERATOR_PID) ✓"
}

# Show service URLs
show_urls() {
    print_status "🎉 FinWatch is now running!"
    echo ""
    echo "📊 Service URLs:"
    echo "  • Streamlit Dashboard: http://localhost:8501"
    echo "  • Airflow Web UI:      http://localhost:8080 (admin/admin)"
    echo "  • Grafana Dashboard:   http://localhost:3000 (admin/finwatch)"
    echo "  • Prometheus:          http://localhost:9090"
    echo "  • Spark Master UI:     http://localhost:8081"
    echo "  • Kafka:              localhost:9094"
    echo "  • PostgreSQL:         localhost:5432"
    echo ""
    echo "🔍 To monitor logs:"
    echo "  docker-compose logs -f"
    echo ""
    echo "🛑 To stop all services:"
    echo "  cd Docker && docker-compose down"
    echo ""
}

# Main execution
main() {
    echo "🔍 FinWatch - Real-time Fraud Detection Pipeline"
    echo "================================================"
    
    check_docker
    check_docker_compose
    setup_directories
    
    # Ask user if they want to install dependencies locally
    read -p "Do you want to install Python dependencies locally? (y/n): " -n 1 -r
    echo
    if [[ $REPLY =~ ^[Yy]$ ]]; then
        install_dependencies
        train_model
    fi
    
    read -p "Do you want to start the complete infrastructure? (y/n): " -n 1 -r
    echo
    if [[ $REPLY =~ ^[Yy]$ ]]; then
        start_infrastructure
        wait_for_services
        
        read -p "Do you want to start generating sample transactions? (y/n): " -n 1 -r
        echo
        if [[ $REPLY =~ ^[Yy]$ ]]; then
            generate_transactions
        fi
        
        show_urls
    else
        print_warning "Skipping infrastructure start."
        echo "You can start it manually with: cd Docker && docker-compose up --build"
    fi
}

# Handle script interruption
trap 'print_warning "Script interrupted. Cleaning up..."; exit 1' INT

# Run main function
main "$@"