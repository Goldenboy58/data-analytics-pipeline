import csv
import json
import time
import os
from kafka import KafkaProducer

KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'kafka-service:9092')
TOPIC = os.getenv('KAFKA_TOPIC', 'sales')
CSV_FILE = os.getenv('CSV_FILE', 'sales.csv')

print(f"Connecting to Kafka at {KAFKA_BROKER}...")
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    retries=5
)

try:
    print(f"Sending data from {CSV_FILE} to topic '{TOPIC}'...")
    with open(CSV_FILE, 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            row['quantity'] = int(row['quantity'])
            row['price'] = float(row['price'])
            row['revenue'] = round(row['quantity'] * row['price'], 2)
            producer.send(TOPIC, value=row)
            print(f"Sent: {row}")
            time.sleep(0.5)
    producer.flush()
    print("All records sent successfully!")
finally:
    producer.close()
