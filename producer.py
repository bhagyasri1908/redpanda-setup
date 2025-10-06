import pandas as pd
import json
from confluent_kafka import Producer
import time

# --- Redpanda configuration (host access) ---
conf = {
    'bootstrap.servers': 'localhost:9092'  # connect to Redpanda broker on host
}

producer = Producer(conf)
topic = "trade-data"

# --- Read CSV ---
df = pd.read_csv("trades_data.csv")
print(f"Loaded {len(df)} rows from trades_data.csv")
print("Starting to produce messages to Redpanda...")

# --- Delivery callback ---
def delivery_report(err, msg):
    if err:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}]")

# --- Produce messages ---
for _, row in df.iterrows():
    message = row.to_dict()
    producer.produce(topic, json.dumps(message).encode("utf-8"), callback=delivery_report)
    producer.poll(0)  # trigger delivery callbacks
    time.sleep(0.01)  # optional small delay to simulate streaming

# --- Wait for all messages to finish ---
producer.flush()
print("All messages sent!")
