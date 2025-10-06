import json
from confluent_kafka import Consumer, KafkaException

# --- Redpanda configuration ---
conf = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'trade-consumer-group',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(conf)
topic = "trade-data"
consumer.subscribe([topic])

print(f"Subscribed to topic '{topic}'. Waiting for messages...\n")

try:
    while True:
        msg = consumer.poll(1.0)  # 1 second timeout
        if msg is None:
            continue
        if msg.error():
            raise KafkaException(msg.error())

        # Decode the message
        trade = json.loads(msg.value().decode('utf-8'))
        print(f"Received trade: {trade}")

except KeyboardInterrupt:
    print("\nConsumer stopped manually.")

finally:
    consumer.close()
    print("Consumer closed.")
