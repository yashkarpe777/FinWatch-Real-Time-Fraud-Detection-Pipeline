#!/bin/bash
set -e

echo "============================================"
echo "FinWatch Spark Streaming Job Starting..."
echo "============================================"
echo "KAFKA_BOOTSTRAP_SERVERS: ${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"
echo "KAFKA_TOPIC: ${KAFKA_TOPIC:-transactions}"
echo "POSTGRES_DSN: ${POSTGRES_DSN}"
echo "PROMETHEUS_PORT: ${PROMETHEUS_PORT:-9108}"
echo "Python version: $(python3 --version)"
echo "============================================"

# Wait for Kafka to be ready
echo "Waiting for Kafka to be ready..."
sleep 15

# Check if model artifacts exist
echo "Checking model artifacts..."
if [ ! -f "/opt/spark/app/model/artifacts/model.pkl" ]; then
    echo "ERROR: model.pkl not found!"
    ls -la /opt/spark/app/model/artifacts/ 2>/dev/null || echo "Directory not found"
    exit 1
fi

if [ ! -f "/opt/spark/app/model/artifacts/preprocess.pkl" ]; then
    echo "ERROR: preprocess.pkl not found!"
    exit 1
fi

if [ ! -f "/opt/spark/app/model/artifacts/feature_list.json" ]; then
    echo "ERROR: feature_list.json not found!"
    exit 1
fi

echo "✅ All model artifacts found!"

echo "============================================"
echo "Starting Spark Streaming Job..."
echo "============================================"

# Run with PySpark (handles Spark internally)
exec python3 /opt/spark/app/stream_job.py
EOF

chmod +x /mnt/storage/yash/Downloads/yashproject/finwatch/spark/utils/entrypoint.sh