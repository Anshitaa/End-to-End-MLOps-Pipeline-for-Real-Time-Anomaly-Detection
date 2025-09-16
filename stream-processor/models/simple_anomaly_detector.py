#!/usr/bin/env python3
"""
Simple Anomaly Detection Model (No TensorFlow)

This module provides a simple rule-based anomaly detection model
that doesn't require TensorFlow to avoid compatibility issues.
"""

import numpy as np
import pandas as pd
from sklearn.preprocessing import MinMaxScaler
from sklearn.ensemble import IsolationForest
import joblib
import os
from typing import Tuple, List, Dict, Any
import logging

logger = logging.getLogger(__name__)

class SimpleAnomalyDetector:
    """
    Simple anomaly detector using Isolation Forest.
    """
    
    def __init__(self, n_features: int = 5):
        self.n_features = n_features
        self.model = None
        self.scaler = MinMaxScaler()
        self.threshold = None
        
    def train(self, data: np.ndarray, contamination: float = 0.1) -> Dict[str, Any]:
        """
        Train the anomaly detection model.
        
        Args:
            data: Normalized time series data
            contamination: Expected proportion of anomalies
            
        Returns:
            Training history dictionary
        """
        logger.info("Training simple anomaly detection model...")
        
        # Normalize data
        data_scaled = self.scaler.fit_transform(data)
        
        # Train Isolation Forest
        self.model = IsolationForest(
            contamination=contamination,
            random_state=42,
            n_estimators=100
        )
        
        self.model.fit(data_scaled)
        
        # Calculate threshold based on decision scores
        scores = self.model.decision_function(data_scaled)
        self.threshold = np.percentile(scores, 10)  # 10th percentile as threshold
        
        logger.info(f"Model trained successfully. Threshold: {self.threshold:.4f}")
        
        return {'status': 'trained', 'threshold': self.threshold}
    
    def predict_anomalies(self, data: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
        """
        Predict anomalies in the data.
        
        Args:
            data: Normalized time series data
            
        Returns:
            Tuple of (predictions, anomaly_flags)
        """
        if self.model is None:
            raise ValueError("Model not trained. Call train() first.")
        
        # Normalize data
        data_scaled = self.scaler.transform(data)
        
        # Get predictions
        predictions = self.model.predict(data_scaled)
        scores = self.model.decision_function(data_scaled)
        
        # Identify anomalies (predictions == -1 or scores < threshold)
        anomaly_flags = (predictions == -1) | (scores < self.threshold)
        
        return predictions, anomaly_flags
    
    def save_model(self, model_path: str, scaler_path: str):
        """Save the trained model and scaler."""
        if self.model is None:
            raise ValueError("Model not trained. Call train() first.")
        
        # Save model
        joblib.dump(self.model, model_path)
        logger.info(f"Model saved to {model_path}")
        
        # Save scaler
        joblib.dump(self.scaler, scaler_path)
        logger.info(f"Scaler saved to {scaler_path}")
        
        # Save threshold
        threshold_path = model_path.replace('.pkl', '_threshold.txt')
        with open(threshold_path, 'w') as f:
            f.write(str(self.threshold))
        logger.info(f"Threshold saved to {threshold_path}")
    
    def load_model(self, model_path: str, scaler_path: str):
        """Load a trained model and scaler."""
        # Load model
        self.model = joblib.load(model_path)
        logger.info(f"Model loaded from {model_path}")
        
        # Load scaler
        self.scaler = joblib.load(scaler_path)
        logger.info(f"Scaler loaded from {scaler_path}")
        
        # Load threshold
        threshold_path = model_path.replace('.pkl', '_threshold.txt')
        with open(threshold_path, 'r') as f:
            self.threshold = float(f.read().strip())
        logger.info(f"Threshold loaded: {self.threshold}")

def generate_synthetic_data(n_samples: int = 1000, n_features: int = 5, 
                          anomaly_rate: float = 0.1) -> Tuple[np.ndarray, np.ndarray]:
    """
    Generate synthetic time series data for training and testing.
    """
    # Generate normal data with some trend and seasonality
    t = np.linspace(0, 4*np.pi, n_samples)
    
    # Base patterns for each feature
    patterns = [
        np.sin(t) + 0.1 * np.random.randn(n_samples),  # Temperature-like
        np.cos(t) + 0.1 * np.random.randn(n_samples),  # Pressure-like
        np.sin(t/2) + 0.1 * np.random.randn(n_samples),  # Humidity-like
        np.sin(t*2) + 0.1 * np.random.randn(n_samples),  # Vibration-like
        np.sin(t/3) + 0.1 * np.random.randn(n_samples)   # Voltage-like
    ]
    
    # Combine patterns
    data = np.column_stack(patterns)
    
    # Add some noise
    data += 0.05 * np.random.randn(n_samples, n_features)
    
    # Generate anomaly labels
    n_anomalies = int(n_samples * anomaly_rate)
    anomaly_indices = np.random.choice(n_samples, n_anomalies, replace=False)
    
    # Create anomalies
    for idx in anomaly_indices:
        # Randomly select features to make anomalous
        feature_idx = np.random.choice(n_features, size=np.random.randint(1, n_features+1))
        
        for f in feature_idx:
            # Add spike or drop
            if np.random.random() > 0.5:
                data[idx, f] += np.random.uniform(2, 4)  # Spike
            else:
                data[idx, f] -= np.random.uniform(2, 4)  # Drop
    
    # Create labels
    labels = np.zeros(n_samples)
    labels[anomaly_indices] = 1
    
    return data, labels

def train_and_save_model():
    """Train the model and save it for use in streaming application."""
    logger.info("Generating synthetic training data...")
    
    # Generate training data
    X_train, y_train = generate_synthetic_data(n_samples=2000, anomaly_rate=0.05)
    
    # Create and train model
    model = SimpleAnomalyDetector(n_features=5)
    history = model.train(X_train, contamination=0.05)
    
    # Save model
    model_path = "simple_anomaly_detector.pkl"
    scaler_path = "scaler.pkl"
    model.save_model(model_path, scaler_path)
    
    # Test on validation data
    X_test, y_test = generate_synthetic_data(n_samples=500, anomaly_rate=0.1)
    
    _, anomaly_flags = model.predict_anomalies(X_test)
    
    # Calculate metrics
    accuracy = np.mean(anomaly_flags == y_test)
    logger.info(f"Test accuracy: {accuracy:.3f}")
    
    return model_path, scaler_path

if __name__ == "__main__":
    # Configure logging
    logging.basicConfig(level=logging.INFO)
    
    # Train and save model
    model_path, scaler_path = train_and_save_model()
    print(f"Model saved to: {model_path}")
    print(f"Scaler saved to: {scaler_path}")
