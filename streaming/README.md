# streaming

**Owner:** Slava
**Role in pipeline:** Kafka consumer — reads from `polymarket-trades` and writes each message into Cassandra's raw trade log.

## Status
Phase 1 consumer implemented: `consumer.py` reads `polymarket-trades` and writes each message to Cassandra `polymarket.trades_by_market`. It accepts the test message from `ingestion/producer.py` and the puller's trade records. It commits the Kafka offset only after the Cassandra write. Rows are keyed by `record_id`, so a redelivered message overwrites its own row.

## Scope
- Consume from the `polymarket-trades` topic
- Write each message as a row into the Cassandra raw-trades table (see [`sql/`](../sql/) for the table's `.cql` definition, owned by Alvin)
- Phase 1 acceptance: consuming and persisting a test message end-to-end is sufficient

## Verify locally

Apply the Cassandra schema once (see [`sql/README.md`](../sql/README.md)), then:
```
python -m pip install -r streaming/requirements.txt
docker compose exec -T cassandra cqlsh < sql/cassandra_schema.cql
python streaming/consumer.py                                # leave running
python ingestion/producer.py --count 1 --market-id e2e-check   # in a second terminal
docker compose exec cassandra cqlsh -e "SELECT market_id, traded_at, record_id, price, size FROM polymarket.trades_by_market WHERE market_id = 'e2e-check';"
```
The `record_id` printed by the producer should appear in the `cqlsh` output. Connection settings come from `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `CASSANDRA_HOST`, `CASSANDRA_PORT` and `CASSANDRA_KEYSPACE` (see `.env.example`).

See [`docs/proposal/build-plan.docx`](../docs/proposal/build-plan.docx) for full task breakdown and reading list.
