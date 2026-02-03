# Kafka Connect S3 Sink Connector

This connector automatically reads messages from the `raw_prices` Kafka topic and writes them to MinIO (S3-compatible storage).

## Configuration

- **Bucket:** `stock-data`
- **Path:** `raw/YYYY-MM-dd/` (partitioned by date)
- **Format:** JSONL (newline-delimited JSON)
- **Flush:** Every 100 messages

## Register the Connector

After starting the stack, register the connector:

```bash
docker compose exec kafka-connect bash /connectors/register-connector.sh
```

Or manually via REST API:

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @kafka-connect/s3-sink-connector.json
```

## Check Connector Status

```bash
curl http://localhost:8083/connectors/s3-sink-connector/status
```

## View Files in MinIO

1. Open MinIO console: http://localhost:9001
2. Login with credentials from `.env`
3. Browse bucket: `stock-data/raw/`
