#!/usr/bin/env python3
"""
Simple Data Producer (No Kafka)

This script generates simulated IoT sensor data and writes it directly to a file
for the dashboard to consume.
"""

import json
import time
import random
import logging
from datetime import datetime, timezone
import numpy as np
import os

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class SimpleDataProducer:
    """Produces simulated IoT sensor data and saves to file."""
    
    def __init__(self, output_file: str = "sensor_data.json"):
        self.output_file = output_file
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
    
    def _generate_normal_data(self, sensor_id: str, sensor_config: dict) -> dict:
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
    
    def _generate_anomalous_data(self, sensor_id: str, sensor_config: dict) -> dict:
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
    
    def _generate_sensor_data(self) -> dict:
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
    
    def _save_data(self, data: dict):
        """Save data to file."""
        try:
            with open(self.output_file, 'w') as f:
                json.dump(data, f, indent=2)
            
            # Log anomaly detection
            anomalies = [s for s in data['sensors'] if s['is_anomaly']]
            if anomalies:
                logger.warning(f"Generated {len(anomalies)} anomalies: {[a['sensor_id'] for a in anomalies]}")
            else:
                logger.info(f"Generated normal data batch {data['batch_id']}")
                
        except Exception as e:
            logger.error(f"Failed to save data: {e}")
    
    def run(self, interval: float = 1.0):
        """Run the data producer."""
        logger.info("Starting Simple Data Producer...")
        logger.info(f"Producing data every {interval} seconds")
        logger.info(f"Output file: {self.output_file}")
        
        try:
            while self.running:
                # Generate and save sensor data
                data = self._generate_sensor_data()
                self._save_data(data)
                
                # Wait for next interval
                time.sleep(interval)
                
        except KeyboardInterrupt:
            logger.info("Received keyboard interrupt, shutting down...")
        except Exception as e:
            logger.error(f"Unexpected error: {e}")

def main():
    """Main function."""
    import argparse
    
    parser = argparse.ArgumentParser(description='Simple IoT Data Producer')
    parser.add_argument('--output-file', default='sensor_data.json',
                       help='Output file for sensor data (default: sensor_data.json)')
    parser.add_argument('--interval', type=float, default=1.0,
                       help='Data generation interval in seconds (default: 1.0)')
    
    args = parser.parse_args()
    
    # Create and run producer
    producer = SimpleDataProducer(output_file=args.output_file)
    producer.run(interval=args.interval)

if __name__ == "__main__":
    main()
