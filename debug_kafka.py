from kafka import KafkaConsumer
import os

KAFKA_BROKER = "localhost:9092"

print(f"Attempting to connect to {KAFKA_BROKER}...")
try:
    consumer = KafkaConsumer(
        bootstrap_servers=KAFKA_BROKER,
        request_timeout_ms=5000
    )
    print("Connected successfully!")
    print("Topics:", consumer.topics())
    consumer.close()
except Exception as e:
    print(f"Connection failed: {e}")
