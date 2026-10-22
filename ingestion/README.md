# ingestion

**Owner:** Slava
**Role in pipeline:** Kafka producer — polls the Polymarket Gamma API and publishes trade/market events to the `polymarket-trades` Kafka topic.

## Status
Not yet implemented (Phase 1 scaffold).

## Scope
- Poll the Gamma API on a schedule (e.g. every 30s)
- Publish each poll result to the `polymarket-trades` topic
- Phase 1 acceptance: a minimal producer that publishes a test message is sufficient — real Gamma integration can land in Phase 2

## Verify locally

No runnable producer exists yet. When implementation lands, document its exact command above this observation step, then run:

```
docker exec -it polymarket-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --topic polymarket-trades --from-beginning --bootstrap-server localhost:9092
```
You should see your published messages appear.

See [`docs/proposal/build-plan.docx`](../docs/proposal/build-plan.docx) for full task breakdown and reading list.
