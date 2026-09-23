# sql

**Owner:** Alvin
**Role in pipeline:** storage-layer schema — the raw trade log in Cassandra, and the metadata/results tables in MySQL.

## Status
Not yet implemented (Phase 1 scaffold).

## Scope
- `.sql` files here auto-run against the MySQL container on first start (mounted at `/docker-entrypoint-initdb.d` by [`docker-compose.yml`](../docker-compose.yml))
- `.cql` files here define the Cassandra schema (applied manually via `cqlsh`, Cassandra doesn't support init-mount the same way)

### Tables to define
- **MySQL `markets`** — question, category, resolution date, current odds (from Gamma API)
- **MySQL `flagged_windows`** — market ID, window start/end, anomaly score, features (written by `spark-jobs/`, read by `dashboard/`)
- **Cassandra raw trades** — partition key = market ID, clustered by timestamp, so recent trades per market read fast

### Open item
Confirm whether the Gamma API already returns a structured category/tag field before finalizing the `markets.category` column — if it exists, don't duplicate it with NLP topic-clustering later.

See [`docs/proposal/build-plan.docx`](../docs/proposal/build-plan.docx) for full task breakdown and reading list.
