# Use official Spark image as base
FROM apache/spark-py:3.5.0

# Set working directory
WORKDIR /app

# Install system dependencies
USER root
RUN apt-get update && apt-get install -y \
    python3-pip \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements and install Python dependencies
COPY requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt

# Copy application code
COPY stream_processor.py .
COPY models/ ./models/

# Create checkpoint directory
RUN mkdir -p /tmp/checkpoint

# Set environment variables
ENV PYTHONPATH=/app
ENV SPARK_MASTER_URL=spark://spark-master:7077
ENV SPARK_APPLICATION_JAR_LOCATION=/app/stream_processor.py
ENV SPARK_APPLICATION_MAIN_CLASS=stream_processor

# Expose port
EXPOSE 4040

# Run the application
CMD ["spark-submit", "--master", "spark://spark-master:7077", "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0", "stream_processor.py"]
