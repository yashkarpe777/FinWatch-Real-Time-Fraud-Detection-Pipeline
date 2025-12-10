#!/usr/bin/env python3
"""Simple test message for FinWatch using curl to verify Kafka connectivity."""
import subprocess
import json

def send_test_message():
    test_message = {
        "transaction_id": "test-manual-004",
        "user_id": "user-004", 
        "amount": 1500.00,
        "timestamp": "2025-12-07T11:40:00Z",
        "merchant": "TestMerchant",
        "merchant_category": "electronics",
        "transaction_type": "online",
        "card_type": "credit",
        "device_type": "web",
        "latitude": 40.7128,
        "longitude": -74.0060,
        "ip_address": "192.168.1.1",
        "channel": "online",
        "device_id": "device-004",
        "is_fraud": 0
    }
    
    # Use curl to send message to Kafka
    curl_cmd = [
        'curl', '-X', 'POST',
        '-H', 'Content-Type: application/json',
        '-d', json.dumps(test_message),
        'http://localhost:9092/topics/transactions'
    ]
    
    print(f"Sending test message: {test_message['transaction_id']}")
    result = subprocess.run(curl_cmd, capture_output=True, text=True)
    print(f"Curl result: {result}")
    
    if result.returncode == 0:
        print("✅ Message sent successfully to Kafka!")
    else:
        print(f"❌ Failed to send message: {result.stderr}")

if __name__ == "__main__":
    send_test_message()