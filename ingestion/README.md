# ingestion

**Owner:** Slava
**Role in pipeline:** Kafka producer. Publishes the data puller's completed files to Kafka, keyed by `market_id`.

## Status
Implemented (Phase 1). `producer.py` is the file loader decided on 2026-10-22 (see [`STATUS.md`](../STATUS.md)): the puller, [`scripts/pull_polymarket.py`](../scripts/pull_polymarket.py), calls the Polymarket APIs and writes JSONL files, and this loader publishes them.

## What it does
| Source | Topic (env var, default) |
|---|---|
| `data/outbox/ready/trades_*.jsonl` | `KAFKA_TOPIC_TRADES`, `polymarket-trades` |
| `data/outbox/ready/snapshots_*.jsonl` | `KAFKA_TOPIC_SNAPSHOTS`, `polymarket-snapshots` |
| `data/metadata/markets.json`, one message per market, re-sent when the file changes | `KAFKA_TOPIC_MARKETS`, `polymarket-markets` |

- Each line is sent unchanged as the message value. The key is `market_id`, so one market's records stay in order on one partition.
- After Kafka acknowledges every line, the file moves to `data/outbox/processed/` and is kept for replay.
- A file with an unreadable line, or one missing `market_id`/`record_id`, stays in `ready/` and is logged once.
- If Kafka is down, files wait in `ready/` and are retried every scan. A crash between publishing and moving can resend a file, so consumers write by `record_id`.

## Run

In Docker (the `loader` service starts with `docker compose up -d`):
```
docker compose logs -f loader
docker compose run --rm loader python ingestion/producer.py --replay   # resend processed/ into a fresh stack
```

On the VM directly (reads `KAFKA_BOOTSTRAP_SERVERS`, default `localhost:9092`):
```
python -m pip install -r ingestion/requirements.txt
python ingestion/producer.py --once --data data
```

## Verify locally
```
docker exec polymarket-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic polymarket-trades
docker exec -it polymarket-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --topic polymarket-trades --from-beginning --max-messages 3 --property print.key=true --bootstrap-server localhost:9092
```
The offsets for `polymarket-trades`, summed over its partitions, should equal the number of lines in the `trades_*` files under `processed/`.
