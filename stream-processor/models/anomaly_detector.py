#!/usr/bin/env python3
"""
LSTM-based Anomaly Detection Model

This module contains the LSTM model architecture and training utilities
for detecting anomalies in IoT sensor data.
"""

import numpy as np
import pandas as pd
from sklearn.preprocessing import MinMaxScaler
from sklearn.metrics import classification_report, confusion_matrix
import tensorflow as tf
from tensorflow.keras.models import Sequential, load_model
from tensorflow.keras.layers import LSTM, Dense, Dropout
from tensorflow.keras.optimizers import Adam
from tensorflow.keras.callbacks import EarlyStopping, ModelCheckpoint
import joblib
import os
from typing import Tuple, List, Dict, Any
import logging

logger = logging.getLogger(__name__)

class LSTMAutoencoder:
    """
    LSTM Autoencoder for anomaly detection.
    
    The model learns to reconstruct normal patterns and uses reconstruction
    error to identify anomalies.
    """
    
    def __init__(self, sequence_length: int = 10, n_features: int = 5):
        self.sequence_length = sequence_length
        self.n_features = n_features
        self.model = None
        self.scaler = MinMaxScaler()
        self.threshold = None
        
    def _build_model(self) -> Sequential:
        """Build the LSTM autoencoder architecture."""
        model = Sequential([
            # Encoder
            LSTM(64, activation='relu', return_sequences=True, 
                 input_shape=(self.sequence_length, self.n_features)),
            Dropout(0.2),
            LSTM(32, activation='relu', return_sequences=False),
            Dropout(0.2),
            
            # Bottleneck
            Dense(16, activation='relu'),
            
            # Decoder
            Dense(32, activation='relu'),
            Dropout(0.2),
            Dense(64, activation='relu'),
            Dropout(0.2),
            Dense(self.n_features, activation='linear')
        ])
        
        model.compile(optimizer=Adam(learning_rate=0.001), 
                     loss='mse', 
                     metrics=['mae'])
        
        return model
    
    def _create_sequences(self, data: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
        """Create sequences for LSTM training."""
        X, y = [], []
        
        for i in range(self.sequence_length, len(data)):
            X.append(data[i-self.sequence_length:i])
            y.append(data[i])
        
        return np.array(X), np.array(y)
    
    def _calculate_threshold(self, X: np.ndarray, percentile: float = 95) -> float:
        """Calculate anomaly threshold based on reconstruction error."""
        predictions = self.model.predict(X)
        mse = np.mean(np.power(X - predictions, 2), axis=1)
        threshold = np.percentile(mse, percentile)
        return threshold
    
    def train(self, data: np.ndarray, validation_split: float = 0.2, 
              epochs: int = 50, batch_size: int = 32) -> Dict[str, Any]:
        """
        Train the LSTM autoencoder.
        
        Args:
            data: Normalized time series data
            validation_split: Fraction of data to use for validation
            epochs: Number of training epochs
            batch_size: Batch size for training
            
        Returns:
            Training history dictionary
        """
        logger.info("Building LSTM autoencoder model...")
        self.model = self._build_model()
        
        # Create sequences
        X, y = self._create_sequences(data)
        
        # Split data
        split_idx = int(len(X) * (1 - validation_split))
        X_train, X_val = X[:split_idx], X[split_idx:]
        y_train, y_val = y[:split_idx], y[split_idx:]
        
        logger.info(f"Training data shape: {X_train.shape}")
        logger.info(f"Validation data shape: {X_val.shape}")
        
        # Callbacks
        callbacks = [
            EarlyStopping(patience=10, restore_best_weights=True),
            ModelCheckpoint('best_model.h5', save_best_only=True)
        ]
        
        # Train model
        logger.info("Starting training...")
        history = self.model.fit(
            X_train, y_train,
            validation_data=(X_val, y_val),
            epochs=epochs,
            batch_size=batch_size,
            callbacks=callbacks,
            verbose=1
        )
        
        # Calculate threshold
        self.threshold = self._calculate_threshold(X_val)
        logger.info(f"Anomaly threshold: {self.threshold:.4f}")
        
        return history.history
    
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
        
        # Create sequences
        X, y = self._create_sequences(data)
        
        # Get predictions
        predictions = self.model.predict(X)
        
        # Calculate reconstruction error
        mse = np.mean(np.power(X - predictions, 2), axis=1)
        
        # Identify anomalies
        anomaly_flags = mse > self.threshold
        
        return predictions, anomaly_flags
    
    def save_model(self, model_path: str, scaler_path: str):
        """Save the trained model and scaler."""
        if self.model is None:
            raise ValueError("Model not trained. Call train() first.")
        
        # Save model
        self.model.save(model_path)
        logger.info(f"Model saved to {model_path}")
        
        # Save scaler
        joblib.dump(self.scaler, scaler_path)
        logger.info(f"Scaler saved to {scaler_path}")
        
        # Save threshold
        threshold_path = model_path.replace('.h5', '_threshold.txt')
        with open(threshold_path, 'w') as f:
            f.write(str(self.threshold))
        logger.info(f"Threshold saved to {threshold_path}")
    
    def load_model(self, model_path: str, scaler_path: str):
        """Load a trained model and scaler."""
        # Load model
        self.model = load_model(model_path)
        logger.info(f"Model loaded from {model_path}")
        
        # Load scaler
        self.scaler = joblib.load(scaler_path)
        logger.info(f"Scaler loaded from {scaler_path}")
        
        # Load threshold
        threshold_path = model_path.replace('.h5', '_threshold.txt')
        with open(threshold_path, 'r') as f:
            self.threshold = float(f.read().strip())
        logger.info(f"Threshold loaded: {self.threshold}")

def generate_synthetic_data(n_samples: int = 1000, n_features: int = 5, 
                          anomaly_rate: float = 0.1) -> Tuple[np.ndarray, np.ndarray]:
    """
    Generate synthetic time series data for training and testing.
    
    Args:
        n_samples: Number of samples to generate
        n_features: Number of features (sensors)
        anomaly_rate: Fraction of data that should be anomalous
        
    Returns:
        Tuple of (data, labels) where labels indicate if sample is anomaly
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
    
    # Normalize data
    scaler = MinMaxScaler()
    X_train_scaled = scaler.fit_transform(X_train)
    
    # Create and train model
    model = LSTMAutoencoder(sequence_length=10, n_features=5)
    history = model.train(X_train_scaled, epochs=50, batch_size=32)
    
    # Save model
    model_path = "lstm_anomaly_detector.h5"
    scaler_path = "scaler.pkl"
    model.save_model(model_path, scaler_path)
    
    # Test on validation data
    X_test, y_test = generate_synthetic_data(n_samples=500, anomaly_rate=0.1)
    X_test_scaled = scaler.transform(X_test)
    
    _, anomaly_flags = model.predict_anomalies(X_test_scaled)
    
    # Calculate metrics
    accuracy = np.mean(anomaly_flags == y_test[10:])  # Skip first 10 due to sequence length
    logger.info(f"Test accuracy: {accuracy:.3f}")
    
    return model_path, scaler_path

if __name__ == "__main__":
    # Configure logging
    logging.basicConfig(level=logging.INFO)
    
    # Train and save model
    model_path, scaler_path = train_and_save_model()
    print(f"Model saved to: {model_path}")
    print(f"Scaler saved to: {scaler_path}")