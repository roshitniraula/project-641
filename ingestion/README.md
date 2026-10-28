# ingestion

**Owner:** Slava
**Role in pipeline:** Kafka producer — polls the Polymarket Gamma API and publishes trade/market events to the `polymarket-trades` Kafka topic.

## Status
Phase 1 test producer implemented: `producer.py` publishes a test trade message, keyed by `market_id`, to `polymarket-trades`. Real trades will reach Kafka through the file loader `scripts/load_dumps.py` (not built yet; see [`docs/polymarket-data-puller-spec.md`](../docs/polymarket-data-puller-spec.md)).

## Scope
- Poll the Gamma API on a schedule (e.g. every 30s)
- Publish each poll result to the `polymarket-trades` topic
- Phase 1 acceptance: a minimal producer that publishes a test message is sufficient — real Gamma integration can land in Phase 2

## Verify locally

```
python -m pip install -r ingestion/requirements.txt
python ingestion/producer.py --count 1        # add --market-id <id> to use a real market
```
Connection settings come from `KAFKA_BOOTSTRAP_SERVERS` and `KAFKA_TOPIC` (see `.env.example`). Then confirm the message arrived:

```
docker exec -it polymarket-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --topic polymarket-trades --from-beginning --bootstrap-server localhost:9092
```
You should see your published messages appear.

See [`docs/proposal/build-plan.docx`](../docs/proposal/build-plan.docx) for full task breakdown and reading list.
