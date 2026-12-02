#!/usr/bin/env python3
"""Consume the pipeline's Kafka topics into Cassandra and MySQL.

    polymarket-trades     -> Cassandra polymarket.trades_by_market
    polymarket-snapshots  -> Cassandra polymarket.snapshots_by_market; the newest valid
                             snapshot per market also refreshes MySQL markets.current_odds
    polymarket-markets    -> MySQL markets (metadata, plus rules text as unstructured data)

Offsets are committed only after a batch is written, so a crash re-delivers rather
than loses records (at-least-once). Every write is keyed by record_id or market_id,
so a re-delivered record overwrites itself instead of duplicating.

If Kafka, Cassandra or MySQL is not reachable (at startup, or mid-run), the consumer
waits and retries with backoff (1, 2, 4 ... s, capped at STORE_RETRY_MAX_SECONDS)
instead of exiting. A batch whose write fails because a store is down is kept and
retried until it is written; only then are its offsets committed.

    python streaming/consumer.py
"""

import json
import logging
import os
import sys
import time
from datetime import UTC, datetime
from decimal import Decimal

from cassandra import OperationTimedOut, Unavailable, UnresolvableContactPoints, WriteTimeout
from cassandra.cluster import Cluster, NoHostAvailable
from cassandra.concurrent import execute_concurrent_with_args
from kafka import KafkaConsumer
from kafka import errors as kafka_errors
from sqlalchemy import create_engine, text
from sqlalchemy.exc import InterfaceError, OperationalError

log = logging.getLogger("consumer")

TRADES_TOPIC = os.getenv("KAFKA_TOPIC_TRADES", "polymarket-trades")
SNAPSHOTS_TOPIC = os.getenv("KAFKA_TOPIC_SNAPSHOTS", "polymarket-snapshots")
MARKETS_TOPIC = os.getenv("KAFKA_TOPIC_MARKETS", "polymarket-markets")
# Category is derived from the event tags; how to fill it is still OPEN (architecture draft §8,
# sql/README.md). Same display rule as spark-jobs/score_windows_local.py.
BROAD_TAGS = ["Politics", "Crypto", "Sports", "Economy", "Culture", "Tech", "Science", "Business"]
STORE_RETRY_MAX_SECONDS = float(os.getenv("STORE_RETRY_MAX_SECONDS", "60"))

# A write that fails with one of these is retried: the store is down or overloaded, and
# the same batch will succeed once it is back. Anything else (DataError, InvalidRequest...)
# would fail forever, so it raises as before.
STORE_UNAVAILABLE = (NoHostAvailable, OperationTimedOut, Unavailable, WriteTimeout,
                     UnresolvableContactPoints, OperationalError, InterfaceError)
# Creating a KafkaConsumer while Kafka is down. kafka-python 2.x raises NoBrokersAvailable;
# 3.x raises KafkaTimeoutError("Unable to bootstrap from ...").
KAFKA_UNAVAILABLE = tuple(getattr(kafka_errors, name) for name in ("NoBrokersAvailable", "KafkaTimeoutError")
                          if hasattr(kafka_errors, name))

INSERT_TRADE = """
    INSERT INTO trades_by_market (market_id, traded_at, record_id, condition_id, asset_id, outcome, side,
        price, size, proxy_wallet, transaction_hash, collected_at, valid, error, raw_trade)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"""
INSERT_SNAPSHOT = """
    INSERT INTO snapshots_by_market (market_id, collected_at, record_id, batch_id, condition_id, asset_id,
        outcome, source_timestamp_ms, best_bid, best_ask, midpoint, spread, valid, error, raw_book)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"""
UPSERT_MARKET = text("""
    INSERT INTO markets (market_id, condition_id, asset_id, outcome, question, slug, category, tags,
        event_id, event_title, status, resolution_date, rules_text)
    VALUES (:market_id, :condition_id, :asset_id, :outcome, :question, :slug, :category, :tags,
        :event_id, :event_title, :status, :resolution_date, :rules_text) AS new
    ON DUPLICATE KEY UPDATE condition_id = new.condition_id, asset_id = new.asset_id, outcome = new.outcome,
        question = new.question, slug = new.slug, category = new.category, tags = new.tags,
        event_id = new.event_id, event_title = new.event_title, status = new.status,
        resolution_date = new.resolution_date, rules_text = new.rules_text""")
# Only move odds forward: a re-delivered older snapshot must not overwrite a newer one.
UPDATE_ODDS = text("""
    UPDATE markets SET current_odds = :midpoint, best_bid = :best_bid, best_ask = :best_ask,
        odds_updated_at = :collected_at
    WHERE market_id = :market_id AND (odds_updated_at IS NULL OR odds_updated_at <= :collected_at)""")


def parse_time(value):
    """ISO-8601 UTC ('...Z') to a naive UTC datetime, which both drivers store as UTC."""
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC).replace(tzinfo=None)


def to_decimal(value):
    """Exact decimal from the puller's decimal strings; floats would lose precision."""
    return None if value is None else Decimal(str(value))


def category(tags):
    return next((t for t in tags if t in BROAD_TAGS), tags[0] if tags else None)


def trade_row(r):
    return (r["market_id"], parse_time(r["traded_at"]), r["record_id"], r.get("condition_id"),
            r.get("asset_id"), r.get("outcome"), r.get("side"), to_decimal(r.get("price")),
            to_decimal(r.get("size")), r.get("proxy_wallet"), r.get("transaction_hash"),
            parse_time(r.get("collected_at")), r.get("valid"), r.get("error"),
            json.dumps(r.get("raw_trade"), ensure_ascii=False))


def snapshot_row(r):
    return (r["market_id"], parse_time(r["collected_at"]), r["record_id"], r.get("batch_id"),
            r.get("condition_id"), r.get("asset_id"), r.get("outcome"), r.get("source_timestamp_ms"),
            to_decimal(r.get("best_bid")), to_decimal(r.get("best_ask")), to_decimal(r.get("midpoint")),
            to_decimal(r.get("spread")), r.get("valid"), r.get("error"),
            json.dumps(r.get("raw_book"), ensure_ascii=False))


def market_row(m):
    tags = m.get("tags") or []
    return {
        "market_id": m["market_id"],
        "condition_id": m["condition_id"],
        "asset_id": m["asset_id"],
        "outcome": m.get("outcome") or "Yes",
        "question": m.get("question"),
        "slug": m.get("slug"),
        "category": category(tags),
        "tags": json.dumps(tags, ensure_ascii=False),
        "event_id": m.get("event_id"),
        "event_title": m.get("event_title"),
        "status": m.get("status") or "active",
        "resolution_date": parse_time(m.get("end_date")),
        "rules_text": m.get("description"),
    }


def latest_odds(snapshots):
    """Newest valid snapshot per market in this batch, as UPDATE_ODDS parameters."""
    latest = {}
    for r in snapshots:
        if r.get("valid") and r.get("midpoint") is not None:
            if r["market_id"] not in latest or r["collected_at"] > latest[r["market_id"]]["collected_at"]:
                latest[r["market_id"]] = r
    return [{"market_id": r["market_id"], "midpoint": to_decimal(r["midpoint"]),
             "best_bid": to_decimal(r.get("best_bid")), "best_ask": to_decimal(r.get("best_ask")),
             "collected_at": parse_time(r["collected_at"])} for r in latest.values()]


ROW_BUILDERS = {TRADES_TOPIC: trade_row, SNAPSHOTS_TOPIC: snapshot_row, MARKETS_TOPIC: market_row}


def decode(message):
    """The message's record, or None (logged) if it can't be written.

    Bad data is skipped rather than raised: an uncommitted message that always fails
    would be re-delivered after every restart, and the consumer would never get past it.
    """
    try:
        record = json.loads(message.value.decode("utf-8"))
        ROW_BUILDERS[message.topic](record)  # raises on a missing key or an unparseable time
        return record
    except (UnicodeDecodeError, ValueError, KeyError, TypeError, AttributeError) as exc:
        log.warning("skipping %s[%d] offset %d: %r", message.topic, message.partition, message.offset, exc)
        return None


def describe(exc):
    """'<type>: <msg>' on one line, for the retry log messages."""
    return "{}: {}".format(type(exc).__name__, " ".join(str(exc).split()))


class Backoff:
    """1, 2, 4 ... seconds, capped at `cap`; reset() after a success."""

    def __init__(self, cap=STORE_RETRY_MAX_SECONDS):
        self.cap = cap
        self.reset()

    def reset(self):
        self.delay = 1

    def next(self):
        delay = min(self.delay, self.cap)
        self.delay = min(self.delay * 2, self.cap)
        return delay


class Sink:
    def __init__(self):
        self.cluster = self.session = self.mysql = None

    def _open(self):
        self.cluster = Cluster([os.getenv("CASSANDRA_HOST", "localhost")],
                               port=int(os.getenv("CASSANDRA_PORT", "9042")))
        self.session = self.cluster.connect(os.getenv("CASSANDRA_KEYSPACE", "polymarket"))
        self.insert_trade = self.session.prepare(INSERT_TRADE)
        self.insert_snapshot = self.session.prepare(INSERT_SNAPSHOT)
        self.mysql = create_engine("mysql+pymysql://{}:{}@{}:{}/{}".format(
            os.getenv("MYSQL_USER", "app"), os.getenv("MYSQL_PASSWORD", "apppass"),
            os.getenv("MYSQL_HOST", "127.0.0.1"), os.getenv("MYSQL_PORT", "3306"),
            os.getenv("MYSQL_DATABASE", "polymarket")), pool_recycle=3600, pool_pre_ping=True)
        with self.mysql.connect() as conn:
            conn.execute(text("SELECT 1"))

    def connect(self, backoff, wait=None):
        """Open both stores, retrying forever with `backoff`; `wait(seconds)` does the sleeping.

        Any earlier connection is closed first, so a Cassandra that came back on a new
        address is resolved again.
        """
        wait = wait or time.sleep
        while True:
            self.close()
            try:
                self._open()
                log.info("stores connected")
                return
            except Exception as exc:  # noqa: BLE001 - any failure here means "not ready yet"
                self.close()
                delay = backoff.next()
                log.warning("store not ready (%s); retrying in %ss", describe(exc), f"{delay:g}")
                wait(delay)

    def cassandra(self, statement, rows):
        for ok, result in execute_concurrent_with_args(self.session, statement, rows, concurrency=50,
                                                       raise_on_first_error=False):
            if not ok:
                raise result

    def write(self, by_topic):
        """Write one polled batch. Markets go first, so odds updates find their row."""
        markets = by_topic.get(MARKETS_TOPIC, [])
        snapshots = by_topic.get(SNAPSHOTS_TOPIC, [])
        trades = by_topic.get(TRADES_TOPIC, [])
        if markets:
            with self.mysql.begin() as conn:
                conn.execute(UPSERT_MARKET, [market_row(m) for m in markets])
        if trades:
            self.cassandra(self.insert_trade, [trade_row(r) for r in trades])
        if snapshots:
            self.cassandra(self.insert_snapshot, [snapshot_row(r) for r in snapshots])
            odds = latest_odds(snapshots)
            if odds:
                with self.mysql.begin() as conn:
                    conn.execute(UPDATE_ODDS, odds)
        log.info("wrote %d markets, %d trades, %d snapshots", len(markets), len(trades), len(snapshots))

    def close(self):
        for close in (self.cluster and self.cluster.shutdown, self.mysql and self.mysql.dispose):
            if close:
                try:
                    close()
                except Exception as exc:  # noqa: BLE001 - closing a dead connection may fail too
                    log.debug("ignoring close error: %s", describe(exc))
        self.cluster = self.session = self.mysql = None


def connect_kafka(backoff):
    while True:
        try:
            return KafkaConsumer(
                TRADES_TOPIC, SNAPSHOTS_TOPIC, MARKETS_TOPIC,
                bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(","),
                group_id=os.getenv("KAFKA_CONSUMER_GROUP", "polymarket-sink"),
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                max_poll_records=1000)
        except KAFKA_UNAVAILABLE as exc:
            delay = backoff.next()
            log.warning("kafka not ready (%s); retrying in %ss", describe(exc), f"{delay:g}")
            time.sleep(delay)


def keep_alive(consumer):
    """A wait(seconds) that keeps the consumer in its group while a store is down.

    Its partitions are paused, and it polls about once a second so it doesn't exceed
    max_poll_interval_ms and get evicted. A rebalance during the wait can hand it new,
    unpaused partitions; anything such a poll returns is rewound, never skipped.
    """
    def wait(seconds):
        deadline = time.monotonic() + seconds
        while True:
            consumer.pause(*consumer.assignment())
            for partition, messages in consumer.poll(timeout_ms=0).items():
                consumer.seek(partition, messages[0].offset)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(min(1.0, remaining))
    return wait


def write_until_done(sink, consumer, by_topic, backoff):
    """Write the batch, retrying while a store is down. Returns once it is written."""
    paused = False
    wait = keep_alive(consumer)
    try:
        while True:
            try:
                sink.write(by_topic)
                backoff.reset()
                return
            except STORE_UNAVAILABLE as exc:
                delay = backoff.next()
                log.warning("write failed, store unavailable (%s); keeping the batch, retrying in %ss",
                            describe(exc), f"{delay:g}")
                paused = True
                wait(delay)
                sink.connect(backoff, wait)
    finally:
        if paused:
            consumer.resume(*consumer.assignment())


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)
    logging.getLogger("cassandra").setLevel(logging.WARNING)

    backoff = Backoff()
    sink = Sink()
    sink.connect(backoff)
    backoff.reset()
    consumer = connect_kafka(backoff)
    backoff.reset()
    log.info("consumer started: %s, %s, %s -> Cassandra + MySQL", TRADES_TOPIC, SNAPSHOTS_TOPIC, MARKETS_TOPIC)
    try:
        while True:
            polled = consumer.poll(timeout_ms=1000)
            if not polled:
                continue
            by_topic = {}
            for partition, messages in polled.items():
                records = [r for r in map(decode, messages) if r is not None]
                by_topic.setdefault(partition.topic, []).extend(records)
            write_until_done(sink, consumer, by_topic, backoff)
            try:
                consumer.commit()
            except kafka_errors.CommitFailedError as exc:
                # A rebalance happened while the batch was written; it will be re-delivered,
                # and the writes are idempotent.
                log.warning("commit failed, batch will be re-delivered (%s)", describe(exc))
    except KeyboardInterrupt:
        log.info("consumer stopped")
        return 0
    finally:
        consumer.close()
        sink.close()


if __name__ == "__main__":
    sys.exit(main())
