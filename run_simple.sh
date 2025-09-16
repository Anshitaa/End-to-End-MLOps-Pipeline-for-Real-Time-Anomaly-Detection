#!/bin/bash

echo "🚀 Starting Simple MLOps Pipeline (No Kafka)"

# Check if Docker is running
if ! docker ps > /dev/null 2>&1; then
    echo "❌ Docker is not running. Please start Docker Desktop first."
    exit 1
fi

# Start infrastructure (only PostgreSQL for now)
echo "🏗️ Starting infrastructure..."
docker-compose up -d postgres

# Wait for services to start
echo "⏳ Waiting for services to start..."
sleep 10

# Start simple components
echo "🔄 Starting simple pipeline components..."

# Start data producer in background
echo "📊 Starting data producer..."
python simple_producer.py &
PRODUCER_PID=$!

# Start API server in background
echo "🌐 Starting API server..."
python simple_api_server.py &
API_PID=$!

echo "✅ Simple pipeline components started:"
echo "  - Data Producer (PID: $PRODUCER_PID)"
echo "  - API Server (PID: $API_PID)"
echo ""
echo "🌐 Access Points:"
echo "  - Dashboard: visualization/dashboard/index.html"
echo "  - API Server: http://localhost:5001"
echo "  - Data File: sensor_data.json"
echo ""
echo "🛑 To stop: kill $PRODUCER_PID $API_PID && docker-compose down"
