from kafka import KafkaConsumer
import json
 
consumer = KafkaConsumer(
    "polymarket-trades",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    group_id="polymarket-python-consumer",
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)
 
print("Kafka consumer started. Waiting for messages...")
 
try:
    for message in consumer:
        data = message.value
 
        print("Received message:")
        print("Market ID:", data.get("market_id"))
        print("Price:", data.get("price"))
        print("Volume:", data.get("volume"))
        print("Timestamp:", data.get("timestamp"))
        print("----------------------------")
 
except KeyboardInterrupt:
    print("Consumer stopped.")
 
finally:
    consumer.close()
