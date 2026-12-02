# streaming

**Owner:** Slava
**Role in pipeline:** Kafka consumer. Writes the pipeline's topics into the two stores: Cassandra for the raw event log, and MySQL for market metadata.

## Status
Implemented (Phase 1). Verified with live data on 2026-10-22: 8,278 trades and 10 snapshots in Cassandra, and 10 markets with rules text and odds in MySQL. Replaying every file left the counts unchanged.

## What it does
| Topic | Writes to |
|---|---|
| `polymarket-trades` | Cassandra `polymarket.trades_by_market` |
| `polymarket-snapshots` | Cassandra `polymarket.snapshots_by_market`. The newest valid snapshot per market also updates MySQL `markets.current_odds`, `best_bid`, `best_ask` and `odds_updated_at`, and only moves them forward in time |
| `polymarket-markets` | MySQL `markets` upsert: metadata, `tags` (JSON), `category` (first broad tag; still an OPEN decision), and `rules_text` (the unstructured rules / resolution text) |

Table definitions are in [`sql/`](../sql/). Offsets are committed only after a batch is written (at-least-once). Writes are keyed by `record_id` (Cassandra) or `market_id` (MySQL), so a re-delivered message overwrites itself instead of duplicating. If a write fails because Cassandra or MySQL is down, the consumer keeps the batch, waits, reconnects and writes the same batch again; its offsets are committed only once it's written (see [Restarts and outages](#restarts-and-outages)). Any other write error still makes the process exit, and Compose restarts it to consume the uncommitted batch again. A message that can never be written (invalid JSON, a missing key such as `traded_at`, an unparseable time) is logged as `skipping <topic>[<partition>] offset <n>` and skipped, so one bad message can't hold the consumer in a restart loop.

## Restarts and outages
The consumer doesn't crash-loop when a store or Kafka is down. It waits and retries with backoff: 1, 2, 4 … seconds, capped at `STORE_RETRY_MAX_SECONDS` (default 60), and back to 1 s after any success.

| When | What it does | Log line |
|---|---|---|
| Startup, Cassandra or MySQL not reachable | Retries opening both stores (Cassandra session plus prepared statements, MySQL `SELECT 1`) forever | `store not ready (<type>: <msg>); retrying in <n>s`, then `stores connected` |
| Startup, Kafka not reachable | Retries creating the Kafka consumer | `kafka not ready (<type>: <msg>); retrying in <n>s` |
| Mid-run, a write fails because a store is unavailable (`NoHostAvailable`, `OperationTimedOut`, `Unavailable`, `WriteTimeout`, `UnresolvableContactPoints`, SQLAlchemy `OperationalError` / `InterfaceError`) | Keeps the batch uncommitted, pauses its partitions, reconnects and retries the same batch until it's written, then resumes and commits. While it waits it polls Kafka about once a second, so it stays in the consumer group (`max_poll_interval_ms` is 300 s) | `write failed, store unavailable (<type>: <msg>); keeping the batch, retrying in <n>s` |
| The commit after a write fails because the group rebalanced | Logs it and carries on; the batch is re-delivered and the writes are idempotent | `commit failed, batch will be re-delivered (...)` |

Any other write error (for example `DataError` or `InvalidRequest`) isn't retried, because it would fail forever and stall the consumer: the process exits as before. Records that can never be written are still skipped by `decode()`.

Verify (the restart count must not change while Cassandra is down):
```
docker compose stop cassandra
docker compose restart consumer; sleep 5; docker inspect -f '{{.RestartCount}}' polymarket-consumer
sleep 60; docker inspect -f '{{.RestartCount}}' polymarket-consumer             # same number
docker compose logs --since 70s consumer | grep "store not ready"
docker compose start cassandra; sleep 150
docker compose logs --since 150s consumer | grep -E "stores connected|wrote "
docker exec polymarket-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group polymarket-sink                                            # LAG 0, or falling
```
Unit tests (fake Kafka and stores, no stack needed): `docker compose run --rm --no-deps consumer python -m pytest -q streaming/tests`.

## Run

In Docker (the `consumer` service starts with `docker compose up -d`):
```
docker compose logs -f consumer
```

On the VM directly (reads `KAFKA_*`, `CASSANDRA_*` and `MYSQL_*` from the environment, defaulting to localhost):
```
python -m pip install -r streaming/requirements.txt
python streaming/consumer.py
```

## Verify locally
```
docker exec polymarket-cassandra cqlsh -e "SELECT count(*) FROM polymarket.trades_by_market"
docker exec polymarket-cassandra cqlsh -e "SELECT market_id, traded_at, price, size, side FROM polymarket.trades_by_market WHERE market_id = '<id>' LIMIT 5"
docker exec -it polymarket-mysql mysql --default-character-set=utf8mb4 -u app -p polymarket \
  -e "SELECT market_id, category, current_odds, LEFT(rules_text, 60) FROM markets"
```
The Cassandra trade count should equal the trade lines in `data/outbox/processed/trades_*`. Running `docker compose run --rm loader python ingestion/producer.py --replay` must not change it. Persistence in Cassandra is the acceptance boundary; seeing messages in a Kafka console consumer is not enough.
