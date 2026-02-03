import json
import os

from kafka import KafkaConsumer
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "raw_prices")
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "test-consumer-group")


def build_consumer() -> KafkaConsumer:
    """Create a Kafka consumer that reads JSON messages from a topic."""
    return KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",  # Start from beginning if no offset exists
        enable_auto_commit=True,
    )


def main() -> None:
    """Continuously read and print messages from Kafka."""
    consumer = build_consumer()
    print(f"Listening to topic: {KAFKA_TOPIC}")
    
    try:
        # Continuously poll for new messages
        for message in consumer:
            event = message.value
            ticker = event.get("ticker", "UNKNOWN")
            price = event.get("last_price", "N/A")
            timestamp = event.get("timestamp", "N/A")
            
            print(f"Received: {ticker} @ ${price} | {timestamp}")
            
    except KeyboardInterrupt:
        print("\nShutting down consumer...")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
