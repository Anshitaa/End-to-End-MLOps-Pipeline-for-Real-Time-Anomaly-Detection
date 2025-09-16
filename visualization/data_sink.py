#!/usr/bin/env python3
"""
Data Sink for Anomaly Detection Pipeline

This script consumes processed anomaly data from Kafka and writes it to PostgreSQL
for visualization in Tableau/Power BI.
"""

import json
import logging
import signal
import sys
from datetime import datetime, timezone
from typing import Dict, Any
import psycopg2
from psycopg2.extras import RealDictCursor
from kafka import KafkaConsumer
import argparse

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class DataSink:
    """Consumes processed anomaly data and writes to PostgreSQL."""
    
    def __init__(self, kafka_bootstrap_servers: str = "localhost:9092",
                 kafka_topic: str = "processed-anomalies",
                 postgres_host: str = "localhost",
                 postgres_port: int = 5432,
                 postgres_db: str = "anomaly_detection",
                 postgres_user: str = "postgres",
                 postgres_password: str = "postgres"):
        
        self.kafka_bootstrap_servers = kafka_bootstrap_servers
        self.kafka_topic = kafka_topic
        self.postgres_config = {
            'host': postgres_host,
            'port': postgres_port,
            'database': postgres_db,
            'user': postgres_user,
            'password': postgres_password
        }
        
        self.consumer = None
        self.db_connection = None
        self.running = True
        
        # Statistics
        self.records_processed = 0
        self.anomalies_detected = 0
        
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
                self.kafka_topic,
                bootstrap_servers=self.kafka_bootstrap_servers,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                key_deserializer=lambda k: k.decode('utf-8') if k else None,
                auto_offset_reset='latest',
                group_id='data-sink'
            )
            logger.info(f"Connected to Kafka at {self.kafka_bootstrap_servers}")
            logger.info(f"Consuming from topic: {self.kafka_topic}")
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {e}")
            raise
    
    def _connect_postgres(self):
        """Connect to PostgreSQL database."""
        try:
            self.db_connection = psycopg2.connect(**self.postgres_config)
            self.db_connection.autocommit = True
            logger.info(f"Connected to PostgreSQL at {self.postgres_config['host']}:{self.postgres_config['port']}")
            
            # Create table if it doesn't exist
            self._create_table()
            
        except Exception as e:
            logger.error(f"Failed to connect to PostgreSQL: {e}")
            raise
    
    def _create_table(self):
        """Create the anomalies table if it doesn't exist."""
        create_table_sql = """
        CREATE TABLE IF NOT EXISTS anomalies (
            id SERIAL PRIMARY KEY,
            batch_id VARCHAR(255),
            processing_timestamp TIMESTAMP,
            sensor_id VARCHAR(255),
            sensor_type VARCHAR(255),
            value DECIMAL(10,2),
            original_timestamp TIMESTAMP,
            is_anomaly_ml BOOLEAN,
            is_anomaly_original BOOLEAN,
            anomaly_type VARCHAR(255),
            confidence_score DECIMAL(5,2),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        
        CREATE INDEX IF NOT EXISTS idx_anomalies_sensor_id ON anomalies(sensor_id);
        CREATE INDEX IF NOT EXISTS idx_anomalies_timestamp ON anomalies(processing_timestamp);
        CREATE INDEX IF NOT EXISTS idx_anomalies_is_anomaly ON anomalies(is_anomaly_ml);
        """
        
        try:
            with self.db_connection.cursor() as cursor:
                cursor.execute(create_table_sql)
            logger.info("Database table created/verified successfully")
        except Exception as e:
            logger.error(f"Failed to create table: {e}")
            raise
    
    def _insert_record(self, record: Dict[str, Any]):
        """Insert a single record into PostgreSQL."""
        insert_sql = """
        INSERT INTO anomalies (
            batch_id, processing_timestamp, sensor_id, sensor_type, value,
            original_timestamp, is_anomaly_ml, is_anomaly_original,
            anomaly_type, confidence_score
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        
        try:
            with self.db_connection.cursor() as cursor:
                cursor.execute(insert_sql, (
                    record['batch_id'],
                    record['processing_timestamp'],
                    record['sensor_id'],
                    record['sensor_type'],
                    record['value'],
                    record['original_timestamp'],
                    record['is_anomaly_ml'],
                    record['is_anomaly_original'],
                    record['anomaly_type'],
                    record['confidence_score']
                ))
            
            self.records_processed += 1
            
            if record['is_anomaly_ml']:
                self.anomalies_detected += 1
                logger.warning(f"Anomaly detected: {record['sensor_id']} = {record['value']} "
                             f"(confidence: {record['confidence_score']})")
            else:
                logger.debug(f"Normal reading: {record['sensor_id']} = {record['value']}")
                
        except Exception as e:
            logger.error(f"Failed to insert record: {e}")
    
    def _process_message(self, message):
        """Process a single Kafka message."""
        try:
            record = message.value
            self._insert_record(record)
            
            # Log statistics every 100 records
            if self.records_processed % 100 == 0:
                anomaly_rate = (self.anomalies_detected / self.records_processed) * 100
                logger.info(f"Processed {self.records_processed} records, "
                           f"{self.anomalies_detected} anomalies ({anomaly_rate:.1f}%)")
                
        except Exception as e:
            logger.error(f"Error processing message: {e}")
    
    def run(self):
        """Run the data sink."""
        logger.info("Starting Data Sink...")
        
        self._connect_kafka()
        self._connect_postgres()
        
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
        
        if self.db_connection:
            self.db_connection.close()
            logger.info("PostgreSQL connection closed")
        
        # Final statistics
        if self.records_processed > 0:
            anomaly_rate = (self.anomalies_detected / self.records_processed) * 100
            logger.info(f"Final Statistics:")
            logger.info(f"  Total records processed: {self.records_processed}")
            logger.info(f"  Total anomalies detected: {self.anomalies_detected}")
            logger.info(f"  Anomaly rate: {anomaly_rate:.1f}%")

def main():
    """Main function."""
    parser = argparse.ArgumentParser(description='Anomaly Detection Data Sink')
    parser.add_argument('--kafka-servers', default='localhost:9092',
                       help='Kafka bootstrap servers')
    parser.add_argument('--kafka-topic', default='processed-anomalies',
                       help='Kafka topic to consume from')
    parser.add_argument('--postgres-host', default='localhost',
                       help='PostgreSQL host')
    parser.add_argument('--postgres-port', type=int, default=5432,
                       help='PostgreSQL port')
    parser.add_argument('--postgres-db', default='anomaly_detection',
                       help='PostgreSQL database name')
    parser.add_argument('--postgres-user', default='postgres',
                       help='PostgreSQL username')
    parser.add_argument('--postgres-password', default='postgres',
                       help='PostgreSQL password')
    
    args = parser.parse_args()
    
    # Create and run data sink
    sink = DataSink(
        kafka_bootstrap_servers=args.kafka_servers,
        kafka_topic=args.kafka_topic,
        postgres_host=args.postgres_host,
        postgres_port=args.postgres_port,
        postgres_db=args.postgres_db,
        postgres_user=args.postgres_user,
        postgres_password=args.postgres_password
    )
    
    sink.run()

if __name__ == "__main__":
    main()
