#!/bin/bash

echo "🚀 Starting MLOps Pipeline for Real-Time Anomaly Detection"

# Check if Docker is running
if ! docker ps > /dev/null 2>&1; then
    echo "❌ Docker is not running. Please start Docker Desktop first."
    exit 1
fi

# Start infrastructure
echo "🏗️ Starting infrastructure..."
docker-compose up -d

# Wait for services to start
echo "⏳ Waiting for services to start..."
sleep 30

# Train the model
echo "🧠 Training ML model..."
cd stream-processor
python models/simple_anomaly_detector.py
cd ..

# Create Kafka topics
echo "📡 Creating Kafka topics..."
docker exec kafka kafka-topics --create --topic iot-sensor-data --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 || true
docker exec kafka kafka-topics --create --topic processed-anomalies --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 || true

# Start pipeline components
echo "🔄 Starting pipeline components..."

# Start data producer in background
cd data-producer
python producer.py &
PRODUCER_PID=$!
cd ..

# Start data sink in background
cd visualization
python data_sink.py &
SINK_PID=$!
cd ..

# Start API server in background
cd visualization
python api_server.py &
API_PID=$!
cd ..

echo "✅ Pipeline components started:"
echo "  - Data Producer (PID: $PRODUCER_PID)"
echo "  - Data Sink (PID: $SINK_PID)"
echo "  - API Server (PID: $API_PID)"
echo ""
echo "🌐 Access Points:"
echo "  - Dashboard: visualization/dashboard/index.html"
echo "  - Kafka UI: http://localhost:8080"
echo "  - API Server: http://localhost:5000"
echo ""
echo "🛑 To stop: kill $PRODUCER_PID $SINK_PID $API_PID && docker-compose down"
