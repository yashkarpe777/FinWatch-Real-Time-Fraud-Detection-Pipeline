#!/usr/bin/env python3
"""Insert sample transactions for testing."""

import uuid
from datetime import datetime, timedelta
import random
import psycopg2

# Connect to PostgreSQL
conn = psycopg2.connect(
    host="localhost",
    port=5433,
    database="finwatchdb",
    user="finwatch",
    password="finwatch"
)
cur = conn.cursor()

# Generate sample transactions
merchants = ["Amazon", "Walmart", "Target", "Starbucks", "McDonald's", "Gas Station", "Best Buy"]
categories = ["retail", "food", "gas", "electronics", "groceries"]
card_types = ["credit", "debit"]
device_types = ["mobile", "web", "pos"]

for i in range(50):
    transaction_id = str(uuid.uuid4())
    user_id = f"user_{random.randint(1, 100)}"
    amount = round(random.uniform(5.0, 500.0), 2)
    event_timestamp = datetime.now() - timedelta(minutes=random.randint(0, 60))
    merchant = random.choice(merchants)
    merchant_category = random.choice(categories)
    transaction_type = random.choice(["purchase", "refund"])
    card_type = random.choice(card_types)
    device_type = random.choice(device_types)
    latitude = round(random.uniform(25.0, 48.0), 6)
    longitude = round(random.uniform(-125.0, -65.0), 6)
    
    # Simple fraud logic
    fraud_flag = amount > 300 or random.random() < 0.1
    model_score = random.uniform(0.1, 0.9) if fraud_flag else random.uniform(0.01, 0.3)
    
    cur.execute("""
        INSERT INTO transactions_scored (
            transaction_id, user_id, amount, event_timestamp, merchant,
            merchant_category, transaction_type, card_type, device_type,
            latitude, longitude, model_score, fraud_flag
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """, (
        transaction_id, user_id, amount, event_timestamp, merchant,
        merchant_category, transaction_type, card_type, device_type,
        latitude, longitude, model_score, fraud_flag
    ))

conn.commit()
cur.close()
conn.close()

print(f"Inserted 50 sample transactions")