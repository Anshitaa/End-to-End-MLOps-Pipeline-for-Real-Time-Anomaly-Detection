# 🚀 End-to-End MLOps Pipeline for Real-Time Anomaly Detection

A complete MLOps pipeline that demonstrates real-time anomaly detection using simulated IoT sensor data, machine learning models, and a beautiful web dashboard.

## 🎯 Project Overview

This project showcases a production-ready MLOps pipeline with:
- **Real-time data generation** from simulated IoT sensors
- **Machine learning-based anomaly detection** using LSTM and Isolation Forest
- **RESTful API** for data access and monitoring
- **Interactive dashboard** with real-time visualizations
- **Containerization** with Docker and Kubernetes
- **Automated deployment** and monitoring

## 🏗️ Architecture

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   Data Producer │───▶│   ML Processing  │───▶│   API Server    │
│  (IoT Sensors)  │    │  (Anomaly Det.)  │    │   (REST API)    │
└─────────────────┘    └──────────────────┘    └─────────────────┘
                                                         │
                                                         ▼
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   Dashboard     │◀───│  Dashboard Server│◀───│   Data Storage  │
│  (Web UI)       │    │  (Web Server)    │    │   (JSON/DB)     │
└─────────────────┘    └──────────────────┘    └─────────────────┘
```

## 🚀 Quick Start

### Prerequisites
- Python 3.8+
- Docker Desktop
- Git

### Installation

1. **Clone the repository**
```bash
git clone https://github.com/yourusername/mlops-anomaly-detection.git
cd mlops-anomaly-detection
```

2. **Start the complete pipeline**
```bash
./start_complete.sh
```

3. **Access the dashboard**
Open your browser and go to: `http://localhost:5002`

## 📁 Project Structure

```
mlops-anomaly-detection/
├── 📊 Data Generation
│   ├── simple_producer.py          # Main data generator
│   └── data-producer/              # Original Kafka-based producer
│
├── 🤖 Machine Learning
│   ├── stream-processor/
│   │   ├── models/
│   │   │   ├── anomaly_detector.py      # LSTM-based model
│   │   │   └── simple_anomaly_detector.py # Isolation Forest model
│   │   └── stream_processor.py          # Spark streaming processor
│
├── 🌐 API Layer
│   ├── simple_api_server.py        # Main REST API server
│   ├── dashboard_server.py         # Web server for dashboard
│   └── visualization/
│       ├── api_server.py           # Original API server
│       └── data_sink.py            # Database sink
│
├── 📱 Visualization
│   └── visualization/dashboard/
│       └── index.html              # Real-time dashboard
│
├── 🐳 Containerization
│   ├── docker-compose.yml          # Local development
│   ├── stream-processor/Dockerfile # ML service container
│   └── k8s/                        # Kubernetes manifests
│
├── 🔧 Utilities
│   ├── setup.sh                    # Automated setup
│   ├── start_complete.sh           # Start entire pipeline
│   ├── monitor.sh                  # System monitoring
│   └── restart_pipeline.sh         # Restart services
│
└── 📚 Documentation
    └── README.md                   # This file
```

## 🎮 Usage

### Start the Pipeline
```bash
# Method 1: Complete startup (recommended)
./start_complete.sh

# Method 2: Manual startup
python simple_producer.py &      # Terminal 1
python simple_api_server.py &    # Terminal 2
python dashboard_server.py &     # Terminal 3
```

### Monitor the System
```bash
# Check system status
./monitor.sh

# View live data
curl http://localhost:5001/api/recent

# Check anomalies
curl http://localhost:5001/api/anomalies
```

### Access Points
- **Dashboard**: http://localhost:5002
- **API Server**: http://localhost:5001
- **API Health**: http://localhost:5001/api/health

## 🔧 Configuration

### Sensor Types
- **Temperature**: 20-30°C (normal range)
- **Pressure**: 1000-1020 hPa
- **Humidity**: 40-80%
- **Vibration**: 0.3-0.7 (normal range)
- **Voltage**: 210-230V

### Anomaly Detection
- **Anomaly Rate**: 5% (configurable)
- **Detection Methods**: LSTM Autoencoder, Isolation Forest
- **Real-time Processing**: 1-second intervals

## 🛠️ Development

### Adding New Sensors
1. Modify `simple_producer.py` to add new sensor types
2. Update the dashboard HTML to display new data
3. Extend the API endpoints if needed

### Customizing Anomaly Detection
1. Modify `stream-processor/models/anomaly_detector.py`
2. Adjust detection thresholds and parameters
3. Retrain the model with new data

### API Endpoints
- `GET /api/health` - System health check
- `GET /api/recent` - Latest sensor data
- `GET /api/anomalies` - Detected anomalies
- `GET /api/stats` - System statistics
- `GET /api/sensors` - Available sensors

## 🐳 Docker Deployment

### Local Development
```bash
docker-compose up -d
```

### Production Deployment
```bash
# Build the ML service
docker build -t mlops-anomaly-detection ./stream-processor

# Deploy to Kubernetes
kubectl apply -f k8s/
```

## 📊 Monitoring & Observability

### Metrics
- **Data Throughput**: Records per second
- **Anomaly Detection Rate**: Anomalies per minute
- **System Health**: API response times
- **Resource Usage**: CPU, memory, disk

### Logging
- **Data Producer**: Sensor data generation logs
- **API Server**: Request/response logs
- **Dashboard**: User interaction logs

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add some amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📝 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🙏 Acknowledgments

- **Chart.js** for beautiful visualizations
- **Flask** for the API framework
- **TensorFlow/Keras** for machine learning
- **Docker** for containerization
- **Kubernetes** for orchestration

## 📞 Support

If you have any questions or need help:
- Open an issue on GitHub
- Check the documentation
- Review the code examples

---

**Built with ❤️ for the MLOps community**