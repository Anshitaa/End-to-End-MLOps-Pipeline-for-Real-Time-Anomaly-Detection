#!/usr/bin/env python3
"""
Spark Streaming Application for Real-Time Anomaly Detection

This application consumes IoT sensor data from Kafka, applies LSTM-based
anomaly detection, and publishes results to another Kafka topic.
"""

import json
import logging
import numpy as np
import pandas as pd
from datetime import datetime, timezone
from typing import Dict, Any, List, Tuple
import joblib
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, struct, lit, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType, TimestampType
from pyspark.streaming import StreamingContext
from pyspark.streaming.kafka import KafkaUtils
from pyspark.sql.streaming import DataStreamWriter

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class AnomalyDetectionProcessor:
    """Spark Streaming processor for real-time anomaly detection."""
    
    def __init__(self, kafka_bootstrap_servers: str = "localhost:9092",
                 input_topic: str = "iot-sensor-data",
                 output_topic: str = "processed-anomalies"):
        self.kafka_bootstrap_servers = kafka_bootstrap_servers
        self.input_topic = input_topic
        self.output_topic = output_topic
        
        # Initialize Spark session
        self.spark = self._create_spark_session()
        
        # Load pre-trained model
        self.model = None
        self.scaler = None
        self.threshold = None
        self._load_model()
        
        # Define schema for incoming data
        self.input_schema = self._define_input_schema()
        
    def _create_spark_session(self) -> SparkSession:
        """Create Spark session with necessary configurations."""
        return SparkSession.builder \
            .appName("AnomalyDetectionStreaming") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
            .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
            .getOrCreate()
    
    def _define_input_schema(self) -> StructType:
        """Define schema for incoming Kafka messages."""
        sensor_schema = StructType([
            StructField("sensor_id", StringType(), True),
            StructField("sensor_type", StringType(), True),
            StructField("value", DoubleType(), True),
            StructField("timestamp", StringType(), True),
            StructField("is_anomaly", BooleanType(), True),
            StructField("anomaly_type", StringType(), True)
        ])
        
        return StructType([
            StructField("batch_id", StringType(), True),
            StructField("timestamp", StringType(), True),
            StructField("sensors", StructType([StructField("array", sensor_schema, True)]))
        ])
    
    def _load_model(self):
        """Load the pre-trained LSTM model and scaler."""
        try:
            # In a real deployment, these would be loaded from a model registry
            model_path = "models/lstm_anomaly_detector.h5"
            scaler_path = "models/scaler.pkl"
            threshold_path = "models/lstm_anomaly_detector_threshold.txt"
            
            if os.path.exists(model_path) and os.path.exists(scaler_path):
                import tensorflow as tf
                self.model = tf.keras.models.load_model(model_path)
                self.scaler = joblib.load(scaler_path)
                
                if os.path.exists(threshold_path):
                    with open(threshold_path, 'r') as f:
                        self.threshold = float(f.read().strip())
                
                logger.info("Model loaded successfully")
            else:
                logger.warning("Model files not found. Using rule-based detection.")
                self.model = None
                
        except Exception as e:
            logger.error(f"Failed to load model: {e}")
            self.model = None
    
    def _detect_anomalies_ml(self, sensor_data: List[Dict[str, Any]]) -> List[bool]:
        """Detect anomalies using the LSTM model."""
        if self.model is None:
            return self._detect_anomalies_rule_based(sensor_data)
        
        try:
            # Extract values and normalize
            values = np.array([[s['value'] for s in sensor_data]])
            values_scaled = self.scaler.transform(values)
            
            # For simplicity, we'll use a single prediction
            # In practice, you'd maintain a sliding window
            prediction = self.model.predict(values_scaled.reshape(1, 1, -1))
            
            # Calculate reconstruction error
            mse = np.mean(np.power(values_scaled - prediction, 2))
            
            # Return anomaly flags for all sensors
            is_anomaly = mse > self.threshold
            return [is_anomaly] * len(sensor_data)
            
        except Exception as e:
            logger.error(f"ML anomaly detection failed: {e}")
            return self._detect_anomalies_rule_based(sensor_data)
    
    def _detect_anomalies_rule_based(self, sensor_data: List[Dict[str, Any]]) -> List[bool]:
        """Fallback rule-based anomaly detection."""
        anomaly_flags = []
        
        for sensor in sensor_data:
            value = sensor['value']
            sensor_type = sensor['sensor_type']
            
            # Define thresholds for different sensor types
            thresholds = {
                'temperature': (15, 35),
                'pressure': (1000, 1030),
                'humidity': (20, 80),
                'vibration': (0, 2),
                'voltage': (200, 240)
            }
            
            min_val, max_val = thresholds.get(sensor_type, (0, 100))
            is_anomaly = value < min_val or value > max_val
            anomaly_flags.append(is_anomaly)
        
        return anomaly_flags
    
    def _process_batch(self, batch_df, batch_id):
        """Process a batch of data."""
        try:
            # Convert to Pandas for easier processing
            batch_pandas = batch_df.toPandas()
            
            processed_records = []
            
            for _, row in batch_pandas.iterrows():
                # Parse the sensors data
                sensors_data = json.loads(row['sensors']) if isinstance(row['sensors'], str) else row['sensors']
                
                # Detect anomalies
                anomaly_flags = self._detect_anomalies_ml(sensors_data)
                
                # Create processed records
                for i, sensor in enumerate(sensors_data):
                    processed_record = {
                        'batch_id': row['batch_id'],
                        'processing_timestamp': datetime.now(timezone.utc).isoformat(),
                        'sensor_id': sensor['sensor_id'],
                        'sensor_type': sensor['sensor_type'],
                        'value': sensor['value'],
                        'original_timestamp': sensor['timestamp'],
                        'is_anomaly_ml': anomaly_flags[i],
                        'is_anomaly_original': sensor.get('is_anomaly', False),
                        'anomaly_type': sensor.get('anomaly_type', None),
                        'confidence_score': 0.95 if anomaly_flags[i] else 0.05
                    }
                    processed_records.append(processed_record)
            
            # Convert back to Spark DataFrame and write to output topic
            if processed_records:
                processed_df = self.spark.createDataFrame(processed_records)
                
                # Write to Kafka
                processed_df.selectExpr("to_json(struct(*)) AS value") \
                    .write \
                    .format("kafka") \
                    .option("kafka.bootstrap.servers", self.kafka_bootstrap_servers) \
                    .option("topic", self.output_topic) \
                    .save()
                
                logger.info(f"Processed batch {batch_id}: {len(processed_records)} records")
                
                # Log anomalies
                anomalies = [r for r in processed_records if r['is_anomaly_ml']]
                if anomalies:
                    logger.warning(f"Detected {len(anomalies)} anomalies in batch {batch_id}")
                    for anomaly in anomalies:
                        logger.warning(f"  - {anomaly['sensor_id']}: {anomaly['value']}")
        
        except Exception as e:
            logger.error(f"Error processing batch {batch_id}: {e}")
    
    def start_streaming(self):
        """Start the streaming application."""
        logger.info("Starting anomaly detection streaming application...")
        
        # Read from Kafka
        kafka_df = self.spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", self.kafka_bootstrap_servers) \
            .option("subscribe", self.input_topic) \
            .option("startingOffsets", "latest") \
            .load()
        
        # Parse JSON messages
        parsed_df = kafka_df.select(
            from_json(col("value").cast("string"), self.input_schema).alias("data")
        ).select("data.*")
        
        # Process each batch
        query = parsed_df.writeStream \
            .foreachBatch(self._process_batch) \
            .option("checkpointLocation", "/tmp/checkpoint") \
            .start()
        
        logger.info("Streaming application started. Waiting for termination...")
        
        try:
            query.awaitTermination()
        except KeyboardInterrupt:
            logger.info("Received interrupt signal, stopping...")
            query.stop()
    
    def stop(self):
        """Stop the Spark session."""
        if self.spark:
            self.spark.stop()

def main():
    """Main function."""
    import argparse
    
    parser = argparse.ArgumentParser(description='Anomaly Detection Stream Processor')
    parser.add_argument('--kafka-servers', default='localhost:9092',
                       help='Kafka bootstrap servers')
    parser.add_argument('--input-topic', default='iot-sensor-data',
                       help='Input Kafka topic')
    parser.add_argument('--output-topic', default='processed-anomalies',
                       help='Output Kafka topic')
    
    args = parser.parse_args()
    
    # Create and run processor
    processor = AnomalyDetectionProcessor(
        kafka_bootstrap_servers=args.kafka_servers,
        input_topic=args.input_topic,
        output_topic=args.output_topic
    )
    
    try:
        processor.start_streaming()
    finally:
        processor.stop()

if __name__ == "__main__":
    main()
