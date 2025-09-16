#!/usr/bin/env python3
"""
Basic Kafka Consumer for Data Validation

This script consumes data from the iot-sensor-data topic to validate
that the producer is working correctly.
"""

import json
import logging
from kafka import KafkaConsumer
import argparse
import signal
import sys

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class DataValidator:
    """Validates data flow from Kafka topic."""
    
    def __init__(self, kafka_bootstrap_servers: str = "localhost:9092", 
                 topic: str = "iot-sensor-data"):
        self.kafka_bootstrap_servers = kafka_bootstrap_servers
        self.topic = topic
        self.consumer = None
        self.running = True
        
        # Statistics
        self.message_count = 0
        self.anomaly_count = 0
        
        # Setup signal handlers
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully."""
        logger.info(f"Received signal {signum}, shutting down gracefully...")
        self.running = False
    
    def _connect_kafka(self):
        """Connect to Kafka consumer."""
        try:
            self.consumer = KafkaConsumer(
                self.topic,
                bootstrap_servers=self.kafka_bootstrap_servers,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                key_deserializer=lambda k: k.decode('utf-8') if k else None,
                auto_offset_reset='latest',
                group_id='data-validator'
            )
            logger.info(f"Connected to Kafka at {self.kafka_bootstrap_servers}")
            logger.info(f"Consuming from topic: {self.topic}")
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {e}")
            raise
    
    def _process_message(self, message):
        """Process a single message."""
        try:
            data = message.value
            self.message_count += 1
            
            # Count anomalies
            anomalies = [s for s in data['sensors'] if s['is_anomaly']]
            if anomalies:
                self.anomaly_count += len(anomalies)
                logger.warning(f"Batch {data['batch_id']}: {len(anomalies)} anomalies detected")
                for anomaly in anomalies:
                    logger.warning(f"  - {anomaly['sensor_id']} ({anomaly['sensor_type']}): "
                                 f"{anomaly['value']} - {anomaly['anomaly_type']}")
            else:
                logger.info(f"Batch {data['batch_id']}: Normal data")
            
            # Log statistics every 10 messages
            if self.message_count % 10 == 0:
                anomaly_rate = (self.anomaly_count / (self.message_count * 5)) * 100
                logger.info(f"Statistics: {self.message_count} batches processed, "
                           f"{self.anomaly_count} anomalies detected "
                           f"({anomaly_rate:.1f}% anomaly rate)")
                
        except Exception as e:
            logger.error(f"Error processing message: {e}")
    
    def run(self):
        """Run the data validator."""
        logger.info("Starting Data Validator...")
        
        self._connect_kafka()
        
        try:
            for message in self.consumer:
                if not self.running:
                    break
                    
                self._process_message(message)
                
        except KeyboardInterrupt:
            logger.info("Received keyboard interrupt, shutting down...")
        except Exception as e:
            logger.error(f"Unexpected error: {e}")
        finally:
            self._cleanup()
    
    def _cleanup(self):
        """Clean up resources."""
        if self.consumer:
            self.consumer.close()
            logger.info("Kafka consumer closed")
        
        # Final statistics
        if self.message_count > 0:
            anomaly_rate = (self.anomaly_count / (self.message_count * 5)) * 100
            logger.info(f"Final Statistics:")
            logger.info(f"  Total batches processed: {self.message_count}")
            logger.info(f"  Total anomalies detected: {self.anomaly_count}")
            logger.info(f"  Anomaly rate: {anomaly_rate:.1f}%")

def main():
    """Main function."""
    parser = argparse.ArgumentParser(description='IoT Data Validator')
    parser.add_argument('--kafka-servers', default='localhost:9092',
                       help='Kafka bootstrap servers (default: localhost:9092)')
    parser.add_argument('--topic', default='iot-sensor-data',
                       help='Kafka topic name (default: iot-sensor-data)')
    
    args = parser.parse_args()
    
    # Create and run validator
    validator = DataValidator(
        kafka_bootstrap_servers=args.kafka_servers,
        topic=args.topic
    )
    
    validator.run()

if __name__ == "__main__":
    main()
