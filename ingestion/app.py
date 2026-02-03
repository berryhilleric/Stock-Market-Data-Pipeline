import json
import os
import time
import random
from datetime import datetime, timezone

import yfinance as yf # Yahoo Finance API client. Libary that fetches financial data using Yahoo Finance api's
from kafka import KafkaProducer
from dotenv import load_dotenv

# Load environment variables (e.g., from .env when running locally)
load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "raw_prices")
TICKER_FILE = os.getenv("TICKER_FILE", "tickers.txt")
RETRY_SECONDS = int(os.getenv("RETRY_SECONDS", "5"))
USE_MOCK_DATA = os.getenv("USE_MOCK_DATA", "false").lower() == "true"

# Mock data base prices for realistic simulation
MOCK_PRICES = {
    "AAPL": 230.0,
    "MSFT": 420.0,
    "GOOGL": 140.0,
    "AMZN": 185.0,
    "NVDA": 875.0,
    "TSLA": 250.0,
    "META": 510.0,
    "BRK-B": 380.0,
    "JPM": 195.0,
    "V": 275.0,
}


def load_tickers(path: str) -> list[str]:
    """Read ticker symbols from a file (one per line)."""
    with open(path, "r", encoding="utf-8") as file:
        return [line.strip() for line in file if line.strip() and not line.startswith("#")]


def build_producer() -> KafkaProducer:
    """Create a Kafka producer that sends JSON-encoded messages."""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        retries=5,
        linger_ms=50,
        acks="all",
    )


def generate_mock_price(ticker: str, previous_close: float | None = None) -> dict:
    """Generate realistic mock stock price data (random walk simulation)."""
    base_price = MOCK_PRICES.get(ticker, 100.0)
    if previous_close:
        base_price = previous_close
    
    # Random walk: ±0.5% to ±3% daily movement
    daily_return = random.uniform(-0.03, 0.03)
    close = base_price * (1 + daily_return)
    open_price = base_price
    high = max(open_price, close) * random.uniform(1.0, 1.02)
    low = min(open_price, close) * random.uniform(0.98, 1.0)
    volume = random.randint(1_000_000, 50_000_000)
    
    now = datetime.now(timezone.utc).isoformat()
    
    return {
        "ticker": ticker,
        "timestamp": now,
        "last_price": round(close, 2),
        "open": round(open_price, 2),
        "high": round(high, 2),
        "low": round(low, 2),
        "volume": volume,
        "previous_close": round(base_price, 2),
        "currency": "USD",
        "source": "mock",
    }


def fetch_latest_price(ticker: str) -> dict:
    """Fetch latest price info (from mock data or Yahoo Finance)."""
    if USE_MOCK_DATA:
        return generate_mock_price(ticker)
    
    data = yf.Ticker(ticker)
    # yfinance fetch happens here - get last 5 days to ensure data even on weekends
    hist = data.history(period="5d")
    
    if hist.empty:
        raise ValueError(f"No data available for {ticker}")
    
    latest = hist.iloc[-1]
    now = datetime.now(timezone.utc).isoformat()
    
    return {
        "ticker": ticker,
        "timestamp": now,
        "last_price": float(latest["Close"]),
        "open": float(latest["Open"]),
        "high": float(latest["High"]),
        "low": float(latest["Low"]),
        "volume": int(latest["Volume"]),
        "previous_close": float(hist.iloc[-2]["Close"]) if len(hist) > 1 else float(latest["Close"]),
        "currency": "USD",
        "source": "yfinance",
    }


def main() -> None:
    # Load tickers and initialize Kafka producer
    tickers = load_tickers(TICKER_FILE)
    producer = build_producer()
    
    mode = "MOCK" if USE_MOCK_DATA else "LIVE"
    print(f"Starting ingestion in {mode} mode")

    # Fetch latest price for each ticker and publish to Kafka
    for ticker in tickers:
        try:
            event = fetch_latest_price(ticker)
            producer.send(KAFKA_TOPIC, event) # Send event to Kafka topic
            print(f"sent: {ticker} @ ${event.get('last_price')} ({mode})")
        except Exception as exc:  # noqa: BLE001
            print(f"error: {ticker} -> {exc}")
            time.sleep(RETRY_SECONDS)

    # Ensure all messages are delivered before exiting
    producer.flush()
    producer.close()
    print(f"Ingestion complete. Sent {len(tickers)} prices.")


if __name__ == "__main__":
    main()
