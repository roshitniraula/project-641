"""Publish test trade messages to Kafka every --interval seconds.

Phase 1 stand-in for the Gamma poller. Real trades will come from the puller's
files via scripts/load_dumps.py (see docs/polymarket-data-puller-spec.md).

    python ingestion/producer.py                      # one message every 30 s until Ctrl+C
    python ingestion/producer.py --count 1            # send one message and exit
    python ingestion/producer.py --market-id 1235549  # use a real market id from the registry
"""
import argparse
import json
import os
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

parser = argparse.ArgumentParser(description="Publish test messages to the trades topic.")
parser.add_argument("--market-id", default="test-001")
parser.add_argument("--interval", type=float, default=30)
parser.add_argument("--count", type=int, default=0, help="stop after this many messages (0 = run forever)")
args = parser.parse_args()

topic = os.getenv("KAFKA_TOPIC", "polymarket-trades")
producer = KafkaProducer(
    bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda data: json.dumps(data).encode("utf-8"),
)

print(f"Kafka producer started, topic {topic}...")

sent = 0
try:
    while True:
        message = {
            "record_id": f"test:{uuid.uuid4().hex}",
            "market_id": args.market_id,
            "price": 0.65,
            "volume": 100,
            "timestamp": datetime.now(timezone.utc).isoformat()
        }

        # Keyed by market_id so one market's messages stay in order on one partition.
        producer.send(topic, key=message["market_id"], value=message).get(timeout=10)

        print("Sent:", message)
        sent += 1
        if args.count and sent >= args.count:
            break

        time.sleep(args.interval)

except KeyboardInterrupt:
    print("Producer stopped.")

finally:
    producer.flush()
    producer.close()
