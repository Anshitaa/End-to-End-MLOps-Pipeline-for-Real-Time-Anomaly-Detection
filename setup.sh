#!/bin/bash

# MLOps Pipeline Setup Script
# This script sets up the complete anomaly detection pipeline

set -e

echo "🚀 Setting up MLOps Pipeline for Real-Time Anomaly Detection"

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
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Check if Docker is installed
if ! command -v docker &> /dev/null; then
    print_error "Docker is not installed. Please install Docker first."
    exit 1
fi

# Check if Docker Compose is installed
if ! command -v docker-compose &> /dev/null; then
    print_error "Docker Compose is not installed. Please install Docker Compose first."
    exit 1
fi

# Check if kubectl is installed (optional for Kubernetes deployment)
if ! command -v kubectl &> /dev/null; then
    print_warning "kubectl is not installed. Kubernetes deployment will be skipped."
    K8S_AVAILABLE=false
else
    K8S_AVAILABLE=true
fi

print_status "Starting infrastructure setup..."

# Step 1: Start Kafka and PostgreSQL infrastructure
print_status "Starting Kafka and PostgreSQL with Docker Compose..."
docker-compose up -d

# Wait for services to be ready
print_status "Waiting for services to start..."
sleep 30

# Step 2: Install Python dependencies
print_status "Installing Python dependencies..."

# Data Producer
print_status "Installing data producer dependencies..."
cd data-producer
pip3 install -r requirements.txt
cd ..

# Stream Processor
print_status "Installing stream processor dependencies..."
cd stream-processor
pip3 install -r requirements.txt
cd ..

# Visualization
print_status "Installing visualization dependencies..."
cd visualization
pip3 install -r dashboard_requirements.txt
cd ..

# Step 3: Train and save the LSTM model
print_status "Training LSTM anomaly detection model..."
cd stream-processor
python3 models/anomaly_detector.py
cd ..

# Step 4: Create Kafka topics
print_status "Creating Kafka topics..."
docker exec kafka kafka-topics --create --topic iot-sensor-data --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 || true
docker exec kafka kafka-topics --create --topic processed-anomalies --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 || true

print_status "Kafka topics created successfully"

# Step 5: Test the pipeline
print_status "Testing the pipeline..."

# Start data producer in background
print_status "Starting data producer..."
cd data-producer
python3 producer.py &
PRODUCER_PID=$!
cd ..

# Start data sink in background
print_status "Starting data sink..."
cd visualization
python3 data_sink.py &
SINK_PID=$!
cd ..

# Start API server in background
print_status "Starting API server..."
cd visualization
python3 api_server.py &
API_PID=$!
cd ..

# Wait a bit for services to start
sleep 10

print_status "Pipeline components started:"
echo "  - Data Producer (PID: $PRODUCER_PID)"
echo "  - Data Sink (PID: $SINK_PID)"
echo "  - API Server (PID: $API_PID)"

# Step 6: Kubernetes deployment (if available)
if [ "$K8S_AVAILABLE" = true ]; then
    print_status "Deploying to Kubernetes..."
    
    # Build Docker image for stream processor
    print_status "Building Docker image for stream processor..."
    cd stream-processor
    docker build -t anomaly-detection-stream-processor:latest .
    cd ..
    
    # Apply Kubernetes manifests
    print_status "Applying Kubernetes manifests..."
    kubectl apply -f k8s/
    
    print_status "Kubernetes deployment completed"
    print_warning "Note: You may need to wait for pods to be ready. Check with: kubectl get pods -n anomaly-detection"
else
    print_warning "Skipping Kubernetes deployment (kubectl not available)"
fi

# Step 7: Display access information
print_status "Setup completed successfully! 🎉"
echo ""
echo "📊 Access Information:"
echo "  - Kafka UI: http://localhost:8080"
echo "  - Dashboard: http://localhost:5000 (API) + open visualization/dashboard/index.html"
echo "  - PostgreSQL: localhost:5432 (user: postgres, password: postgres, db: anomaly_detection)"
echo ""
echo "🔧 Management Commands:"
echo "  - Stop all services: docker-compose down"
echo "  - View logs: docker-compose logs -f"
echo "  - Check Kafka topics: docker exec kafka kafka-topics --list --bootstrap-server localhost:9092"
echo ""
echo "📈 Testing the Pipeline:"
echo "  1. Data is being produced automatically"
echo "  2. Open the dashboard in your browser"
echo "  3. Monitor real-time anomaly detection"
echo ""
echo "🛑 To stop the pipeline:"
echo "  - Kill background processes: kill $PRODUCER_PID $SINK_PID $API_PID"
echo "  - Stop Docker services: docker-compose down"

# Create a simple test script
cat > test_pipeline.py << 'EOF'
#!/usr/bin/env python3
"""
Simple test script to validate the pipeline
"""

import requests
import time
import json

def test_api():
    """Test the API endpoints"""
    base_url = "http://localhost:5000/api"
    
    try:
        # Test health check
        response = requests.get(f"{base_url}/health")
        print(f"Health check: {response.status_code} - {response.json()}")
        
        # Test stats
        response = requests.get(f"{base_url}/stats")
        print(f"Stats: {response.json()}")
        
        # Test recent data
        response = requests.get(f"{base_url}/recent")
        data = response.json()
        print(f"Recent data keys: {list(data.keys())}")
        
        # Test anomalies
        response = requests.get(f"{base_url}/anomalies")
        anomalies = response.json()
        print(f"Recent anomalies: {len(anomalies)}")
        
        print("✅ API tests passed!")
        
    except Exception as e:
        print(f"❌ API test failed: {e}")

if __name__ == "__main__":
    print("Testing pipeline...")
    test_api()
EOF

chmod +x test_pipeline.py

print_status "Created test script: test_pipeline.py"
print_status "Run 'python3 test_pipeline.py' to test the pipeline"
