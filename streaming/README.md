# streaming

**Owner:** Slava
**Role in pipeline:** Kafka consumer — reads from `polymarket-trades` and writes each message into Cassandra's raw trade log.

## Status
Not yet implemented (Phase 1 scaffold).

## Scope
- Consume from the `polymarket-trades` topic
- Write each message as a row into the Cassandra raw-trades table (see [`sql/`](../sql/) for the table's `.cql` definition, owned by Alvin)
- Phase 1 acceptance: consuming and persisting a test message end-to-end is sufficient

See [`docs/proposal/build-plan.docx`](../docs/proposal/build-plan.docx) for full task breakdown and reading list.
