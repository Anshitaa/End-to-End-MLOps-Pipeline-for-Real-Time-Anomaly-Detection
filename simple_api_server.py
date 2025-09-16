#!/usr/bin/env python3
"""
Simple API Server (No Database)

This server provides REST API endpoints for the dashboard to consume
sensor data from a JSON file.
"""

import json
import logging
from flask import Flask, jsonify, request
from flask_cors import CORS
from datetime import datetime, timedelta
import os
import random

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = Flask(__name__)
CORS(app)

# Configuration
DATA_FILE = "sensor_data.json"
STATS_FILE = "stats.json"

def load_sensor_data():
    """Load sensor data from file."""
    try:
        if os.path.exists(DATA_FILE):
            with open(DATA_FILE, 'r') as f:
                return json.load(f)
        return None
    except Exception as e:
        logger.error(f"Error loading sensor data: {e}")
        return None

def load_stats():
    """Load or create stats."""
    try:
        if os.path.exists(STATS_FILE):
            with open(STATS_FILE, 'r') as f:
                return json.load(f)
    except Exception as e:
        logger.error(f"Error loading stats: {e}")
    
    # Return default stats
    return {
        'totalRecords': 0,
        'anomalyCount': 0,
        'anomalyRate': 0.0
    }

def save_stats(stats):
    """Save stats to file."""
    try:
        with open(STATS_FILE, 'w') as f:
            json.dump(stats, f, indent=2)
    except Exception as e:
        logger.error(f"Error saving stats: {e}")

@app.route('/api/stats', methods=['GET'])
def get_stats():
    """Get overall statistics."""
    stats = load_stats()
    return jsonify(stats)

@app.route('/api/recent', methods=['GET'])
def get_recent_data():
    """Get recent sensor data for charts."""
    data = load_sensor_data()
    if not data:
        return jsonify({
            'temperature': [],
            'pressure': [],
            'humidity': [],
            'vibration': [],
            'voltage': []
        })
    
    # Convert to chart format
    sensor_data = {
        'temperature': [],
        'pressure': [],
        'humidity': [],
        'vibration': [],
        'voltage': []
    }
    
    for sensor in data['sensors']:
        sensor_type = sensor['sensor_type']
        if sensor_type in sensor_data:
            sensor_data[sensor_type].append({
                'timestamp': sensor['timestamp'],
                'value': sensor['value'],
                'is_anomaly': sensor['is_anomaly']
            })
    
    return jsonify(sensor_data)

@app.route('/api/anomalies', methods=['GET'])
def get_anomalies():
    """Get recent anomalies."""
    data = load_sensor_data()
    if not data:
        return jsonify([])
    
    anomalies = []
    for sensor in data['sensors']:
        if sensor['is_anomaly']:
            anomalies.append({
                'timestamp': sensor['timestamp'],
                'sensor_id': sensor['sensor_id'],
                'sensor_type': sensor['sensor_type'],
                'value': sensor['value'],
                'confidence_score': 0.95
            })
    
    return jsonify(anomalies)

@app.route('/api/sensors', methods=['GET'])
def get_sensors():
    """Get list of all sensors."""
    data = load_sensor_data()
    if not data:
        return jsonify([])
    
    sensors = []
    for sensor in data['sensors']:
        sensors.append({
            'sensor_id': sensor['sensor_id'],
            'sensor_type': sensor['sensor_type']
        })
    
    return jsonify(sensors)

@app.route('/api/health', methods=['GET'])
def health_check():
    """Health check endpoint."""
    return jsonify({'status': 'healthy', 'timestamp': datetime.now().isoformat()})

if __name__ == '__main__':
    logger.info("Starting Simple API server...")
    app.run(host='0.0.0.0', port=5001, debug=True)
