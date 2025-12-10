#!/usr/bin/env python3
"""Generate training data CSV for FinWatch model."""

import csv
import json
import random
import uuid
from datetime import datetime, timedelta

MERCHANT_CATEGORIES = [
    "grocery", "electronics", "travel", "fuel", "restaurants", 
    "fashion", "utilities", "gaming"
]

MERCHANTS = [
    "FreshKart", "ElectroWorld", "SkyFly Airlines", "FuelMax", 
    "SpiceHub", "UrbanStyle", "PowerGrid", "GameZone"
]

DEVICE_TYPES = ["mobile", "web", "pos"]
CARD_TYPES = ["credit", "debit", "prepaid"]
CHANNELS = ["in_store", "online", "atm"]
TRANSACTION_TYPES = ["chip", "swipe", "online", "contactless"]

def generate_transaction(is_fraud=False):
    user_id = f"user_{random.randint(1, 200):04d}"
    amount = round(random.uniform(50, 20000), 2)
    timestamp = (datetime.now() - timedelta(minutes=random.randint(0, 1440))).isoformat() + "Z"
    merchant_idx = random.randrange(len(MERCHANTS))
    
    lat = round(random.uniform(8.0, 37.0), 6)
    lon = round(random.uniform(68.0, 97.0), 6)
    
    transaction = {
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
        "device_id": f"device-{random.randint(1, 50):03d}",
        "is_fraud": 1 if is_fraud else 0
    }
    
    if is_fraud:
        # Make fraud patterns more obvious
        if random.random() < 0.3:
            transaction["amount"] = round(random.uniform(100000, 500000), 2)
        elif random.random() < 0.3:
            transaction["device_id"] = f"device-hot-{random.randint(100, 999)}"
        elif random.random() < 0.2:
            hour = int(timestamp[11:13])
            if 6 <= hour <= 22:
                new_hour = random.choice([1, 2, 3, 23, 0])
                new_timestamp = timestamp.replace(f"{hour:02d}:", f"{new_hour:02d}:")
                transaction["timestamp"] = new_timestamp
    
    return transaction

def main():
    num_records = 1000
    fraud_rate = 0.05
    
    output_file = "data/raw/transactions.csv"
    
    with open(output_file, 'w', newline='') as csvfile:
        fieldnames = [
            "transaction_id", "user_id", "amount", "timestamp", "merchant",
            "merchant_category", "transaction_type", "card_type", "device_type",
            "latitude", "longitude", "ip_address", "channel", "device_id", "is_fraud"
        ]
        writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
        writer.writeheader()
        
        for i in range(num_records):
            is_fraud = random.random() < fraud_rate
            transaction = generate_transaction(is_fraud)
            writer.writerow(transaction)
            
            if (i + 1) % 100 == 0:
                print(f"Generated {i + 1} records...")
    
    print(f"Generated {num_records} training records with {fraud_rate:.0%} fraud rate")
    print(f"Saved to {output_file}")

if __name__ == "__main__":
    main()