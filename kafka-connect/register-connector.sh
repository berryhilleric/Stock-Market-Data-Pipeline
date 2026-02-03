#!/bin/bash

# Wait for Kafka Connect to be ready
echo "Waiting for Kafka Connect to start..."
until curl -s http://kafka-connect:8083/ > /dev/null; do
  sleep 5
done

echo "Kafka Connect is ready. Registering S3 sink connector..."

# Register the S3 sink connector
curl -X POST http://kafka-connect:8083/connectors \
  -H "Content-Type: application/json" \
  -d @/connectors/s3-sink-connector.json

echo "S3 sink connector registered successfully!"
