#!/usr/bin/env python3
"""Simple test producer for FinWatch Kafka."""
import json
import time
from kafka import KafkaProducer

def send_test_message():
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    test_message = {
        "transaction_id": "test-manual-001",
        "user_id": "user-001", 
        "amount": 1500.00,
        "timestamp": "2025-12-07T11:30:00Z",
        "merchant": "TestMerchant",
        "merchant_category": "electronics",
        "transaction_type": "online",
        "card_type": "credit",
        "device_type": "web",
        "latitude": 40.7128,
        "longitude": -74.0060,
        "ip_address": "192.168.1.1",
        "channel": "online",
        "device_id": "device-001",
        "is_fraud": 0
    }
    
    print(f"Sending test message: {test_message['transaction_id']}")
    future = producer.send('transactions', test_message)
    result = future.get(timeout=10)
    print(f"Message sent successfully: {result}")
    producer.close()

if __name__ == "__main__":
    send_test_message()