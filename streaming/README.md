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

Table definitions are in [`sql/`](../sql/). Offsets are committed only after a batch is written (at-least-once). Writes are keyed by `record_id` (Cassandra) or `market_id` (MySQL), so a re-delivered message overwrites itself instead of duplicating. If a write fails, the process exits, Compose restarts it, and the uncommitted batch is consumed again. A message that can never be written (invalid JSON, a missing key such as `traded_at`, an unparseable time) is logged as `skipping <topic>[<partition>] offset <n>` and skipped, so one bad message can't hold the consumer in a restart loop.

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
