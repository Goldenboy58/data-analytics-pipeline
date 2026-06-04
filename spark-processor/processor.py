import json
import os
import psycopg2
from kafka import KafkaConsumer
from collections import defaultdict

KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'kafka-service:9092')
TOPIC = os.getenv('KAFKA_TOPIC', 'sales')
PG_HOST = os.getenv('PG_HOST', 'postgresql-service')
PG_DB = os.getenv('PG_DB', 'analytics')
PG_USER = os.getenv('PG_USER', 'admin')
PG_PASSWORD = os.getenv('PG_PASSWORD')

def get_db():
    return psycopg2.connect(host=PG_HOST, database=PG_DB, user=PG_USER, password=PG_PASSWORD)

def init_db():
    conn = get_db()
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS sales_summary (
            id SERIAL PRIMARY KEY,
            date DATE,
            product VARCHAR(100),
            category VARCHAR(100),
            region VARCHAR(50),
            total_quantity INT,
            total_revenue NUMERIC(10,2),
            created_at TIMESTAMP DEFAULT NOW()
        )
    """)
    conn.commit()
    cur.close()
    conn.close()
    print("Database initialized!")

def save_summary(records):
    conn = get_db()
    cur = conn.cursor()
    for key, data in records.items():
        cur.execute("""
            INSERT INTO sales_summary (date, product, category, region, total_quantity, total_revenue)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (data['date'], data['product'], data['category'], data['region'],
              data['total_quantity'], data['total_revenue']))
    conn.commit()
    cur.close()
    conn.close()
    print(f"Saved {len(records)} aggregated records to PostgreSQL")

print("Initializing database...")
init_db()

print(f"Connecting to Kafka at {KAFKA_BROKER}, topic '{TOPIC}'...")
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=KAFKA_BROKER,
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='earliest',
    group_id='spark-processor'
)

print("Processing messages...")
aggregated = defaultdict(lambda: {'total_quantity': 0, 'total_revenue': 0.0})

try:
    for message in consumer:
        row = message.value
        key = f"{row['date']}_{row['product']}_{row['region']}"
        aggregated[key]['date'] = row['date']
        aggregated[key]['product'] = row['product']
        aggregated[key]['category'] = row['category']
        aggregated[key]['region'] = row['region']
        aggregated[key]['total_quantity'] += row['quantity']
        aggregated[key]['total_revenue'] += row['revenue']
        print(f"Processed: {row['product']} | Revenue: {row['revenue']}")

        if len(aggregated) >= 5:
            save_summary(aggregated)
            aggregated.clear()
finally:
    consumer.close()
