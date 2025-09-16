#!/usr/bin/env python3
"""
IoT Sensor Data Producer for Anomaly Detection Pipeline

This script simulates IoT sensors generating time-series data and streams it to Kafka.
It introduces occasional anomalous patterns to test the anomaly detection system.
"""

import json
import time
import random
import logging
from datetime import datetime, timezone
from typing import Dict, Any
import numpy as np
from kafka import KafkaProducer
import argparse
import signal
import sys

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class IoTDataProducer:
    """Produces simulated IoT sensor data with occasional anomalies."""
    
    def __init__(self, kafka_bootstrap_servers: str = "localhost:9092", 
                 topic: str = "iot-sensor-data"):
        self.kafka_bootstrap_servers = kafka_bootstrap_servers
        self.topic = topic
        self.producer = None
        self.running = True
        
        # Sensor configuration
        self.sensors = {
            'sensor_001': {'type': 'temperature', 'base_value': 25.0, 'variance': 2.0},
            'sensor_002': {'type': 'pressure', 'base_value': 1013.25, 'variance': 10.0},
            'sensor_003': {'type': 'humidity', 'base_value': 60.0, 'variance': 5.0},
            'sensor_004': {'type': 'vibration', 'base_value': 0.5, 'variance': 0.1},
            'sensor_005': {'type': 'voltage', 'base_value': 220.0, 'variance': 5.0}
        }
        
        # Anomaly patterns
        self.anomaly_patterns = {
            'spike': lambda base, variance: base + random.uniform(3, 5) * variance,
            'drop': lambda base, variance: base - random.uniform(3, 5) * variance,
            'oscillation': lambda base, variance: base + variance * np.sin(time.time() * 10),
            'trend': lambda base, variance: base + random.uniform(-2, 2) * variance * (time.time() % 100) / 100
        }
        
        # Setup signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully."""
        logger.info(f"Received signal {signum}, shutting down gracefully...")
        self.running = False
    
    def _connect_kafka(self):
        """Connect to Kafka broker."""
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=self.kafka_bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                retries=5,
                retry_backoff_ms=1000,
                request_timeout_ms=30000
            )
            logger.info(f"Connected to Kafka at {self.kafka_bootstrap_servers}")
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {e}")
            raise
    
    def _generate_normal_data(self, sensor_id: str, sensor_config: Dict[str, Any]) -> Dict[str, Any]:
        """Generate normal sensor data with some natural variation."""
        base_value = sensor_config['base_value']
        variance = sensor_config['variance']
        
        # Add some natural variation and trend
        trend = np.sin(time.time() / 3600) * 0.1 * variance  # Hourly trend
        noise = random.gauss(0, variance * 0.1)  # Random noise
        value = base_value + trend + noise
        
        return {
            'sensor_id': sensor_id,
            'sensor_type': sensor_config['type'],
            'value': round(value, 2),
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'is_anomaly': False,
            'anomaly_type': None
        }
    
    def _generate_anomalous_data(self, sensor_id: str, sensor_config: Dict[str, Any]) -> Dict[str, Any]:
        """Generate anomalous sensor data."""
        base_value = sensor_config['base_value']
        variance = sensor_config['variance']
        
        # Randomly select an anomaly pattern
        anomaly_type = random.choice(list(self.anomaly_patterns.keys()))
        anomaly_func = self.anomaly_patterns[anomaly_type]
        value = anomaly_func(base_value, variance)
        
        return {
            'sensor_id': sensor_id,
            'sensor_type': sensor_config['type'],
            'value': round(value, 2),
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'is_anomaly': True,
            'anomaly_type': anomaly_type
        }
    
    def _generate_sensor_data(self) -> Dict[str, Any]:
        """Generate data for all sensors."""
        sensor_data = []
        
        for sensor_id, sensor_config in self.sensors.items():
            # 5% chance of anomaly for each sensor
            if random.random() < 0.05:
                data = self._generate_anomalous_data(sensor_id, sensor_config)
            else:
                data = self._generate_normal_data(sensor_id, sensor_config)
            
            sensor_data.append(data)
        
        return {
            'batch_id': f"batch_{int(time.time() * 1000)}",
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'sensors': sensor_data
        }
    
    def _send_to_kafka(self, data: Dict[str, Any]):
        """Send data to Kafka topic."""
        try:
            # Use batch_id as the key for partitioning
            key = data['batch_id']
            self.producer.send(
                topic=self.topic,
                key=key,
                value=data
            )
            self.producer.flush()
            
            # Log anomaly detection
            anomalies = [s for s in data['sensors'] if s['is_anomaly']]
            if anomalies:
                logger.warning(f"Generated {len(anomalies)} anomalies: {[a['sensor_id'] for a in anomalies]}")
            else:
                logger.info(f"Sent normal data batch {data['batch_id']}")
                
        except Exception as e:
            logger.error(f"Failed to send data to Kafka: {e}")
    
    def run(self, interval: float = 1.0):
        """Run the data producer."""
        logger.info("Starting IoT Data Producer...")
        logger.info(f"Producing data every {interval} seconds")
        logger.info(f"Target topic: {self.topic}")
        
        self._connect_kafka()
        
        try:
            while self.running:
                # Generate and send sensor data
                data = self._generate_sensor_data()
                self._send_to_kafka(data)
                
                # Wait for next interval
                time.sleep(interval)
                
        except KeyboardInterrupt:
            logger.info("Received keyboard interrupt, shutting down...")
        except Exception as e:
            logger.error(f"Unexpected error: {e}")
        finally:
            self._cleanup()
    
    def _cleanup(self):
        """Clean up resources."""
        if self.producer:
            self.producer.close()
            logger.info("Kafka producer closed")

def main():
    """Main function."""
    parser = argparse.ArgumentParser(description='IoT Sensor Data Producer')
    parser.add_argument('--kafka-servers', default='localhost:9092',
                       help='Kafka bootstrap servers (default: localhost:9092)')
    parser.add_argument('--topic', default='iot-sensor-data',
                       help='Kafka topic name (default: iot-sensor-data)')
    parser.add_argument('--interval', type=float, default=1.0,
                       help='Data generation interval in seconds (default: 1.0)')
    
    args = parser.parse_args()
    
    # Create and run producer
    producer = IoTDataProducer(
        kafka_bootstrap_servers=args.kafka_servers,
        topic=args.topic
    )
    
    producer.run(interval=args.interval)

if __name__ == "__main__":
    main()
