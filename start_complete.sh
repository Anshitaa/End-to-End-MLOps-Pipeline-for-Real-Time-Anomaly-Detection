#!/bin/bash

echo "🚀 Starting Complete MLOps Pipeline"
echo "===================================="

# Kill existing processes
echo "🛑 Stopping existing processes..."
pkill -f simple_producer
pkill -f simple_api_server
pkill -f dashboard_server
sleep 2

# Start data producer
echo "📊 Starting data producer..."
python simple_producer.py &
PRODUCER_PID=$!
echo "Data Producer PID: $PRODUCER_PID"

# Wait a moment
sleep 3

# Start API server
echo "🌐 Starting API server..."
python simple_api_server.py &
API_PID=$!
echo "API Server PID: $API_PID"

# Wait for API server to start
sleep 5

# Start dashboard server
echo "📱 Starting dashboard server..."
python dashboard_server.py &
DASHBOARD_PID=$!
echo "Dashboard Server PID: $DASHBOARD_PID"

# Wait for services to start
echo "⏳ Waiting for services to start..."
sleep 5

# Test the system
echo "🧪 Testing the system..."
curl -s http://localhost:5001/api/health > /dev/null
if [ $? -eq 0 ]; then
    echo "✅ API Server is healthy"
else
    echo "❌ API Server is not responding"
fi

curl -s http://localhost:5002 > /dev/null
if [ $? -eq 0 ]; then
    echo "✅ Dashboard Server is healthy"
else
    echo "❌ Dashboard Server is not responding"
fi

echo ""
echo "🎉 Complete MLOps Pipeline Started Successfully!"
echo "================================================"
echo "📊 Data Producer: Running (PID: $PRODUCER_PID)"
echo "🌐 API Server: http://localhost:5001"
echo "📱 Dashboard: http://localhost:5002"
echo ""
echo "🔍 To monitor: ./monitor.sh"
echo "🛑 To stop: pkill -f simple_producer && pkill -f simple_api_server && pkill -f dashboard_server"
echo ""
echo "🌐 Open your browser and go to: http://localhost:5002"
