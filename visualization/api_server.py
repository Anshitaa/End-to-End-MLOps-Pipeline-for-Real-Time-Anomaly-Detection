#!/usr/bin/env python3
"""
Flask API Server for Anomaly Detection Dashboard

This server provides REST API endpoints for the dashboard to consume
anomaly detection data from PostgreSQL.
"""

import logging
import psycopg2
from psycopg2.extras import RealDictCursor
from flask import Flask, jsonify, request
from flask_cors import CORS
from datetime import datetime, timedelta
import json

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = Flask(__name__)
CORS(app)

# Database configuration
DB_CONFIG = {
    'host': 'localhost',
    'port': 5432,
    'database': 'anomaly_detection',
    'user': 'postgres',
    'password': 'postgres'
}

def get_db_connection():
    """Get database connection."""
    try:
        return psycopg2.connect(**DB_CONFIG)
    except Exception as e:
        logger.error(f"Database connection failed: {e}")
        return None

@app.route('/api/stats', methods=['GET'])
def get_stats():
    """Get overall statistics."""
    conn = get_db_connection()
    if not conn:
        return jsonify({'error': 'Database connection failed'}), 500
    
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:
            # Get total records
            cursor.execute("SELECT COUNT(*) as total FROM anomalies")
            total_records = cursor.fetchone()['total']
            
            # Get anomaly count
            cursor.execute("SELECT COUNT(*) as anomalies FROM anomalies WHERE is_anomaly_ml = true")
            anomaly_count = cursor.fetchone()['anomalies']
            
            # Calculate anomaly rate
            anomaly_rate = (anomaly_count / total_records * 100) if total_records > 0 else 0
            
            return jsonify({
                'totalRecords': total_records,
                'anomalyCount': anomaly_count,
                'anomalyRate': round(anomaly_rate, 2)
            })
    
    except Exception as e:
        logger.error(f"Error getting stats: {e}")
        return jsonify({'error': 'Failed to get statistics'}), 500
    finally:
        conn.close()

@app.route('/api/recent', methods=['GET'])
def get_recent_data():
    """Get recent sensor data for charts."""
    conn = get_db_connection()
    if not conn:
        return jsonify({'error': 'Database connection failed'}), 500
    
    try:
        # Get last 20 records for each sensor type
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute("""
                SELECT sensor_type, value, processing_timestamp, is_anomaly_ml
                FROM anomalies 
                WHERE processing_timestamp >= NOW() - INTERVAL '10 minutes'
                ORDER BY processing_timestamp DESC
                LIMIT 100
            """)
            
            records = cursor.fetchall()
            
            # Group by sensor type
            sensor_data = {
                'temperature': [],
                'pressure': [],
                'humidity': [],
                'vibration': [],
                'voltage': []
            }
            
            for record in records:
                sensor_type = record['sensor_type']
                if sensor_type in sensor_data:
                    sensor_data[sensor_type].append({
                        'timestamp': record['processing_timestamp'].isoformat(),
                        'value': float(record['value']),
                        'is_anomaly': record['is_anomaly_ml']
                    })
            
            # Sort by timestamp and limit to 20 per sensor
            for sensor_type in sensor_data:
                sensor_data[sensor_type].sort(key=lambda x: x['timestamp'])
                sensor_data[sensor_type] = sensor_data[sensor_type][-20:]
            
            return jsonify(sensor_data)
    
    except Exception as e:
        logger.error(f"Error getting recent data: {e}")
        return jsonify({'error': 'Failed to get recent data'}), 500
    finally:
        conn.close()

@app.route('/api/anomalies', methods=['GET'])
def get_anomalies():
    """Get recent anomalies."""
    conn = get_db_connection()
    if not conn:
        return jsonify({'error': 'Database connection failed'}), 500
    
    try:
        limit = request.args.get('limit', 10, type=int)
        
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute("""
                SELECT processing_timestamp, sensor_id, sensor_type, value, confidence_score
                FROM anomalies 
                WHERE is_anomaly_ml = true
                ORDER BY processing_timestamp DESC
                LIMIT %s
            """, (limit,))
            
            anomalies = cursor.fetchall()
            
            result = []
            for anomaly in anomalies:
                result.append({
                    'timestamp': anomaly['processing_timestamp'].isoformat(),
                    'sensor_id': anomaly['sensor_id'],
                    'sensor_type': anomaly['sensor_type'],
                    'value': float(anomaly['value']),
                    'confidence_score': float(anomaly['confidence_score'])
                })
            
            return jsonify(result)
    
    except Exception as e:
        logger.error(f"Error getting anomalies: {e}")
        return jsonify({'error': 'Failed to get anomalies'}), 500
    finally:
        conn.close()

@app.route('/api/sensors', methods=['GET'])
def get_sensors():
    """Get list of all sensors."""
    conn = get_db_connection()
    if not conn:
        return jsonify({'error': 'Database connection failed'}), 500
    
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute("""
                SELECT DISTINCT sensor_id, sensor_type
                FROM anomalies
                ORDER BY sensor_id
            """)
            
            sensors = cursor.fetchall()
            
            result = []
            for sensor in sensors:
                result.append({
                    'sensor_id': sensor['sensor_id'],
                    'sensor_type': sensor['sensor_type']
                })
            
            return jsonify(result)
    
    except Exception as e:
        logger.error(f"Error getting sensors: {e}")
        return jsonify({'error': 'Failed to get sensors'}), 500
    finally:
        conn.close()

@app.route('/api/health', methods=['GET'])
def health_check():
    """Health check endpoint."""
    return jsonify({'status': 'healthy', 'timestamp': datetime.now().isoformat()})

if __name__ == '__main__':
    logger.info("Starting API server...")
    app.run(host='0.0.0.0', port=5001, debug=True)
