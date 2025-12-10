"""Synthetic credit-card transaction generator for FinWatch.

Generates realistic card swipes with a configurable fraud rate and publishes
JSON payloads to the `transactions` Kafka topic. Useful for local testing of
Phase 2 ingestion pipeline.
"""

from __future__ import annotations

import argparse
import json
import random
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone

from confluent_kafka import Producer

MERCHANT_CATEGORIES = [
    "grocery",
    "electronics",
    "travel",
    "fuel",
    "restaurants",
    "fashion",
    "utilities",
    "gaming",
]

MERCHANTS = [
    "FreshKart",
    "ElectroWorld",
    "SkyFly Airlines",
    "FuelMax",
    "SpiceHub",
    "UrbanStyle",
    "PowerGrid",
    "GameZone",
]

DEVICE_TYPES = ["mobile", "web", "pos"]
CARD_TYPES = ["credit", "debit", "prepaid"]
CHANNELS = ["in_store", "online", "atm"]
TRANSACTION_TYPES = ["chip", "swipe", "online", "contactless"]


@dataclass
class GeneratorConfig:
    bootstrap_servers: str
    topic: str = "transactions"
    min_sleep: float = 0.5
    max_sleep: float = 1.0
    fraud_rate: float = 0.03
    max_events: int | None = None


def _random_geo() -> tuple[float, float]:
    """Return a random (lat, lon) within India's bounding box."""

    lat = random.uniform(8.0, 37.0)
    lon = random.uniform(68.0, 97.0)
    return round(lat, 6), round(lon, 6)


def _base_transaction(user_id: str) -> dict:
    lat, lon = _random_geo()
    amount = round(random.uniform(50, 20000), 2)
    timestamp = datetime.now(timezone.utc).isoformat()
    merchant_idx = random.randrange(len(MERCHANTS))

    return {
        "transaction_id": str(uuid.uuid4()),
        "user_id": user_id,
        "amount": amount,
        "timestamp": timestamp,
        "merchant": MERCHANTS[merchant_idx],
        "merchant_category": MERCHANT_CATEGORIES[merchant_idx],
        "transaction_type": random.choice(TRANSACTION_TYPES),
        "card_type": random.choice(CARD_TYPES),
        "device_type": random.choice(DEVICE_TYPES),
        "latitude": lat,
        "longitude": lon,
        "ip_address": f"192.168.{random.randint(0, 255)}.{random.randint(0, 255)}",
        "channel": random.choice(CHANNELS),
        "device_id": f"device-{random.randint(1, 5):03d}",
        "is_fraud": 0,
    }


def _inject_fraud(txn: dict) -> dict:
    pattern = random.choice(["high_amount", "odd_location", "rapid_fire", "night_owl"])

    if pattern == "high_amount":
        txn["amount"] = round(random.uniform(100000, 500000), 2)
    elif pattern == "odd_location":
        lat, lon = _random_geo()
        txn["latitude"] = lat + random.uniform(10, 20)
        txn["longitude"] = lon + random.uniform(10, 20)
    elif pattern == "rapid_fire":
        txn["device_id"] = f"device-hot-{random.randint(100, 999)}"
    elif pattern == "night_owl":
        timestamp = datetime.now(timezone.utc)
        txn["timestamp"] = timestamp.replace(hour=random.randint(1, 3)).isoformat()

    txn["is_fraud"] = 1
    return txn


def parse_args() -> GeneratorConfig:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9094",
        help="Kafka bootstrap servers (default: localhost:9094)",
    )
    parser.add_argument("--topic", default="transactions", help="Kafka topic name")
    parser.add_argument(
        "--fraud-rate",
        type=float,
        default=0.03,
        help="Fraction of events tagged as fraud (0-1)",
    )
    parser.add_argument(
        "--min-sleep",
        type=float,
        default=0.5,
        help="Minimum seconds between messages",
    )
    parser.add_argument(
        "--max-sleep",
        type=float,
        default=1.0,
        help="Maximum seconds between messages",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=None,
        help="Optional cap on number of events to emit (default: infinite)",
    )

    args = parser.parse_args()
    if args.min_sleep > args.max_sleep:
        parser.error("--min-sleep must be <= --max-sleep")

    return GeneratorConfig(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        min_sleep=args.min_sleep,
        max_sleep=args.max_sleep,
        fraud_rate=args.fraud_rate,
        max_events=args.max_events,
    )


def main() -> None:
    config = parse_args()
    producer = Producer({'bootstrap.servers': config.bootstrap_servers})

    print(
        f"Producing transactions to topic '{config.topic}' with fraud_rate={config.fraud_rate:.0%}"
    )

    user_pool = [f"user-{i:04d}" for i in range(1, 501)]

    try:
        sent = 0
        while True:
            txn = _base_transaction(random.choice(user_pool))
            if random.random() < config.fraud_rate:
                txn = _inject_fraud(txn)

            producer.produce(config.topic, json.dumps(txn).encode('utf-8'))
            producer.poll(0)
            print(
                f"[{txn['timestamp']}] txn_id={txn['transaction_id']} amount={txn['amount']} fraud={txn['is_fraud']}"
            )

            sleep_interval = random.uniform(config.min_sleep, config.max_sleep)
            time.sleep(sleep_interval)

            sent += 1
            if config.max_events is not None and sent >= config.max_events:
                print(f"Reached max events ({config.max_events}); exiting.")
                break
    except KeyboardInterrupt:
        print("Stopping generator...")
    finally:
        producer.flush()


if __name__ == "__main__":
    main()
