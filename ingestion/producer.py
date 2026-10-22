#!/usr/bin/env python3
"""Publish the data puller's completed JSONL files to Kafka.

The puller (scripts/pull_polymarket.py) writes each cycle to <data>/outbox/ready/.
This loader routes every line to a topic by file prefix, keyed by market_id:

    trades_*.jsonl      -> KAFKA_TOPIC_TRADES     (default polymarket-trades)
    snapshots_*.jsonl   -> KAFKA_TOPIC_SNAPSHOTS  (default polymarket-snapshots)
    metadata/markets.json, one message per market, whenever the file changes
                        -> KAFKA_TOPIC_MARKETS    (default polymarket-markets)

Once Kafka acknowledges a whole file it moves to <data>/outbox/processed/ and is
kept for replay. A file with a bad line stays in ready/ and is logged. A crash
between publish and move can resend a file, so consumers must write by record_id.

    python ingestion/producer.py                 # watch ready/ until Ctrl+C
    python ingestion/producer.py --once          # publish what is there, then exit
    python ingestion/producer.py --replay --once # resend processed/ into a fresh stack
"""

import argparse
import hashlib
import json
import logging
import os
import sys
import time
from pathlib import Path

from kafka import KafkaProducer

log = logging.getLogger("loader")

PREFIX_TOPICS = {
    "trades": os.getenv("KAFKA_TOPIC_TRADES", "polymarket-trades"),
    "snapshots": os.getenv("KAFKA_TOPIC_SNAPSHOTS", "polymarket-snapshots"),
}
MARKETS_TOPIC = os.getenv("KAFKA_TOPIC_MARKETS", "polymarket-markets")


class BadFile(Exception):
    """A file that can't be published as-is; str(exc) says why."""


def read_messages(path):
    """(market_id, raw line) per record. Lines are sent as written, not re-serialized."""
    messages = []
    with open(path, encoding="utf-8") as fh:
        for number, line in enumerate(fh, 1):
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError as exc:
                raise BadFile(f"line {number}: invalid JSON ({exc.msg})") from None
            if not isinstance(record, dict) or not record.get("market_id") or not record.get("record_id"):
                raise BadFile(f"line {number}: missing market_id or record_id")
            messages.append((str(record["market_id"]), line.rstrip("\n")))
    return messages


def send_all(producer, topic, messages):
    """Send and wait for every acknowledgement; raises if any send failed."""
    futures = [producer.send(topic, key=key.encode(), value=value.encode()) for key, value in messages]
    producer.flush()
    for future in futures:
        future.get(timeout=30)


def topic_for(path):
    return PREFIX_TOPICS.get(path.name.split("_", 1)[0])


class Loader:
    def __init__(self, producer, data_dir):
        self.producer = producer
        self.ready_dir = data_dir / "outbox" / "ready"
        self.processed_dir = data_dir / "outbox" / "processed"
        self.registry_path = data_dir / "metadata" / "markets.json"
        self.registry_digest = None
        self.bad_files = set()  # logged once, retried only if they change

    def publish_registry(self):
        """Send every market in markets.json when its content has changed since the last send."""
        try:
            raw = self.registry_path.read_bytes()
        except FileNotFoundError:
            return 0
        digest = hashlib.sha256(raw).hexdigest()
        if digest == self.registry_digest:
            return 0
        markets = json.loads(raw)["markets"]
        send_all(self.producer, MARKETS_TOPIC,
                 [(m["market_id"], json.dumps(m, ensure_ascii=False)) for m in markets])
        self.registry_digest = digest
        log.info("published %d markets from %s to %s", len(markets), self.registry_path, MARKETS_TOPIC)
        return len(markets)

    def publish_file(self, path, move):
        topic = topic_for(path)
        if topic is None:
            return 0
        stamp = (path, path.stat().st_mtime_ns)
        if stamp in self.bad_files:
            return 0
        try:
            messages = read_messages(path)
        except BadFile as exc:
            self.bad_files.add(stamp)
            log.error("not publishing %s: %s", path, exc)
            return 0
        send_all(self.producer, topic, messages)
        if move:
            self.processed_dir.mkdir(parents=True, exist_ok=True)
            os.replace(path, self.processed_dir / path.name)
        log.info("published %d records from %s to %s", len(messages), path.name, topic)
        return len(messages)

    def scan(self, replay=False):
        """One pass: registry first, so MySQL knows a market before its records arrive."""
        sent = self.publish_registry()
        source = self.processed_dir if replay else self.ready_dir
        for path in sorted(source.glob("*.jsonl")):
            sent += self.publish_file(path, move=not replay)
        return sent


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--data", type=Path, default=Path(os.getenv("DATA_DIR", "data")),
                        help="puller output directory (default: $DATA_DIR or data)")
    parser.add_argument("--interval", type=float, default=5.0, help="seconds between scans of ready/")
    parser.add_argument("--once", action="store_true", help="scan once and exit")
    parser.add_argument("--replay", action="store_true",
                        help="resend files already in processed/ (implies --once)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)

    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(","),
        acks="all", linger_ms=50, retries=5)
    loader = Loader(producer, args.data)
    log.info("loader started: %s -> Kafka %s", loader.ready_dir, os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    try:
        if args.replay or args.once:
            sent = loader.scan(replay=args.replay)
            log.info("done: %d messages", sent)
            return 0
        while True:
            try:
                loader.scan()
            except Exception:
                # Kafka briefly unavailable, etc. Files stay in ready/ and are retried next scan.
                log.exception("scan failed; retrying in %.0f s", args.interval)
            time.sleep(args.interval)
    except KeyboardInterrupt:
        log.info("loader stopped")
        return 0
    finally:
        producer.close()


if __name__ == "__main__":
    sys.exit(main())
