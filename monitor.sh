#!/bin/bash

echo "🔍 MLOps Pipeline Monitor"
echo "========================="
echo ""

echo "📊 1. Current Data (Latest Sensor Readings):"
echo "--------------------------------------------"
curl -s http://localhost:5001/api/recent | python3 -m json.tool
echo ""

echo "🚨 2. Recent Anomalies:"
echo "----------------------"
curl -s http://localhost:5001/api/anomalies | python3 -m json.tool
echo ""

echo "📈 3. Statistics:"
echo "----------------"
curl -s http://localhost:5001/api/stats | python3 -m json.tool
echo ""

echo "📁 4. Raw Data File (Last 10 lines):"
echo "------------------------------------"
tail -10 sensor_data.json
echo ""

echo "✅ 5. System Status:"
echo "-------------------"
echo "Data Producer: $(ps aux | grep simple_producer | grep -v grep | wc -l | tr -d ' ') process(es) running"
echo "API Server: $(ps aux | grep simple_api_server | grep -v grep | wc -l | tr -d ' ') process(es) running"
echo "Dashboard: Open file:///Users/anshita/Desktop/Projects%20/Anomaly%20Detection/visualization/dashboard/index.html"
