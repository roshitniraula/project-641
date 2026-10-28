from kafka import KafkaProducer
import json
import time
from datetime import datetime, timezone
 
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda data: json.dumps(data).encode("utf-8")
)
 
print("Kafka producer started...")
 
try:
    while True:
        message = {
            "market_id": "test-001",
            "price": 0.65,
            "volume": 100,
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
 
        producer.send(
            "polymarket-trades",
            value=message
        ).get(timeout=10)
 
        print("Sent:", message)
 
        time.sleep(30)
 
except KeyboardInterrupt:
    print("Producer stopped.")
 
finally:
    producer.flush()
    producer.close()
