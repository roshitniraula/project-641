"""Consume trade messages from Kafka and write each one to Cassandra's trades_by_market.

Accepts both message shapes:
  - the test message from ingestion/producer.py: {record_id, market_id, price, volume, timestamp}
  - a puller trade record (scripts/pull_polymarket.py): {record_id, market_id, traded_at, price, size, ...}

Rows are keyed by (market_id, traded_at, record_id), so a redelivered message
overwrites its own row instead of duplicating it.

    python streaming/consumer.py
"""
import hashlib
import json
import os
from datetime import datetime, timezone
from decimal import Decimal

from cassandra.cluster import Cluster
from kafka import KafkaConsumer

INSERT = """
    INSERT INTO trades_by_market (market_id, traded_at, record_id, condition_id, asset_id, outcome, side,
        price, size, proxy_wallet, transaction_hash, collected_at, valid, error, raw_trade)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"""


def parse_time(value):
    if value in (None, ""):
        return None
    return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(timezone.utc)


def to_decimal(value):
    # str() first so floats keep their printed value instead of binary noise.
    return None if value is None else Decimal(str(value))


def to_row(data):
    """Map one message to trades_by_market columns. Raises ValueError if a key column is missing."""
    market_id = data.get("market_id")
    traded_at = parse_time(data.get("traded_at") or data.get("timestamp"))
    if not market_id or traded_at is None:
        raise ValueError("message needs market_id and traded_at/timestamp")
    size = data.get("size", data.get("volume"))
    # Fallback id per sql/README.md: a hash of the fields, so replays stay deterministic.
    record_id = data.get("record_id") or hashlib.sha1(
        f"{market_id}|{traded_at.isoformat()}|{data.get('price')}|{size}".encode()).hexdigest()
    raw = data.get("raw_trade")
    return (
        str(market_id), traded_at, record_id,
        data.get("condition_id"), data.get("asset_id"), data.get("outcome"), data.get("side"),
        to_decimal(data.get("price")), to_decimal(size),
        data.get("proxy_wallet"), data.get("transaction_hash"),
        parse_time(data.get("collected_at")) or datetime.now(timezone.utc),
        data.get("valid", True), data.get("error"),
        json.dumps(raw) if raw is not None else json.dumps(data),
    )


consumer = KafkaConsumer(
    os.getenv("KAFKA_TOPIC", "polymarket-trades"),
    bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    auto_offset_reset="earliest",
    group_id="polymarket-python-consumer",
    # Commit only after the Cassandra write, so a crash redelivers instead of dropping.
    enable_auto_commit=False,
)

cluster = Cluster([os.getenv("CASSANDRA_HOST", "localhost")], port=int(os.getenv("CASSANDRA_PORT", "9042")))
session = cluster.connect(os.getenv("CASSANDRA_KEYSPACE", "polymarket"))
insert = session.prepare(INSERT)

print("Kafka consumer started. Waiting for messages...")

try:
    for message in consumer:
        try:
            row = to_row(json.loads(message.value.decode("utf-8")))
        except ValueError as exc:  # JSONDecodeError is a ValueError too
            print(f"Skipped offset {message.offset}: {exc}")
        else:
            session.execute(insert, row)
            print(f"Stored market {row[0]} at {row[1].isoformat()} ({row[2]})")
        consumer.commit()

except KeyboardInterrupt:
    print("Consumer stopped.")

finally:
    consumer.close()
    cluster.shutdown()
