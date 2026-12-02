# sql

**Owner:** Alvin
**Role in pipeline:** storage-layer schema — the raw trade log in Cassandra, and the metadata/results tables in MySQL.

## Status
Schemas implemented (Phase 1) and verified on the docker-compose stack: MySQL 8.0 tables are created by the init scripts, and the Cassandra 4.1 schema is applied with the command below.

## Files
| File | Store | How it is applied |
|---|---|---|
| `01_markets.sql` | MySQL `markets` | Auto-run on first start of an **empty** MySQL volume |
| `02_flagged_windows.sql` | MySQL `flagged_windows` | Same (runs after 01, alphabetical order) |
| `03_model_runs.sql` | MySQL `model_runs` | On a new volume, by the init scripts; on **every** `docker compose up`, by the `mysql-migrate` one-shot (see Migrations) |
| `cassandra_schema.cql` | Cassandra keyspace `polymarket`: `trades_by_market`, `snapshots_by_market` | **Manually**, see below |

## Apply the Cassandra schema
```
docker compose exec -T cassandra cqlsh < sql/cassandra_schema.cql
```
Safe to re-run (`IF NOT EXISTS`). Wait until the `cassandra` service is healthy first (`./scripts/preflight.sh --running`).

## Migrations
MySQL runs `docker-entrypoint-initdb.d` only when its volume is first created, so a table added later never reaches an existing volume that way. New tables therefore go in a new numbered file, `03_*.sql` or later, that is **idempotent**: `CREATE TABLE IF NOT EXISTS`, and no bare `ALTER`. The `mysql-migrate` service in `docker-compose.yml` applies every `sql/0[3-9]_*.sql` and `sql/[1-9][0-9]_*.sql`, in sorted order, on every `docker compose up`. It waits for MySQL, prints `applied <file>` for each file, stops at the first failure, and exits 0. Any service that needs one of these tables adds `mysql-migrate` to its `depends_on` with `condition: service_completed_successfully`.

```
docker compose ps -a mysql-migrate                      # Exited (0)
docker compose logs mysql-migrate                        # applied /sql/03_model_runs.sql
docker compose up mysql-migrate                          # re-run by hand; safe to repeat
```

`mysql-migrate` does not change tables that `01`/`02` created. A MySQL volume created before 2026-10-22 (commit `06a74bb`) lacks `markets.rules_text` and `flagged_windows.trade_count` / `volume` / `z_score_volume`; then the consumer crash-loops on `Unknown column 'rules_text'` and the scorers fail on `trade_count`. Check with `SHOW COLUMNS FROM markets` and `SHOW COLUMNS FROM flagged_windows`.

## Verify locally
```
docker compose exec mysql mysql -u app -p polymarket -e "show tables;"          # markets, flagged_windows, model_runs
docker compose exec cassandra cqlsh -e "describe keyspaces"                     # polymarket listed
docker compose exec cassandra cqlsh -k polymarket -e "describe tables"          # trades_by_market, snapshots_by_market
```
MySQL init scripts run only when the MySQL volume is created. On a **disposable** stack, `docker compose down -v` then `docker compose up -d` re-runs them (this destroys local data). Otherwise load them by hand:
```
docker compose exec -T mysql mysql -u app -p polymarket < sql/01_markets.sql
docker compose exec -T mysql mysql -u app -p polymarket < sql/02_flagged_windows.sql
```

## Tables
- **`markets`** — `market_id` (PK), `condition_id`, `asset_id` (YES token), `question`, `category`, `tags` (JSON), event id/title, `status`, `resolution_date` (UTC), and `current_odds` / `best_bid` / `best_ask` / `odds_updated_at` (YES-book midpoint, refreshed from valid order-book snapshots). `rules_text` holds the market's rules / resolution text, the project's unstructured data.
- **`flagged_windows`** — `market_id` (FK to `markets`), `window_start` / `window_end` (UTC), `anomaly_score`, `trade_count`, `volume`, `z_score_volume` (shown by the dashboard), and `features` (JSON, every model feature for the window). Unique on `(market_id, window_start, window_end)`, so a re-run of the Spark job updates rather than duplicates. Written by `spark-jobs/`, read by `dashboard/`. Rows for a market are rejected unless that market already exists in `markets`.
- **`model_runs`** — one row per scoring run (`run_id` uuid4, PK). Written by `spark-jobs/`: the job inserts a `running` row, then updates it to `succeeded` or `failed` with `finished_at`, the chosen `k` and `k_source` (`elbow` | `fixed`), the `elbow` cost curve and `cluster_shares` (JSON), the market/window/flag counts, and `model_path` / `features_path`, plus `error` on failure. `engine` is `spark-local`, `spark-yarn` or `pandas` (reserved); CHECK constraints reject any other `status` or `engine`. Indexed on `started_at`. Read by `dashboard/`. The DDL is CONTRACTS §5 in `Assignments/phase-02/CONTRACTS.md`, copied verbatim.
- **`trades_by_market` (Cassandra)** — partition key `market_id`, clustered by `traded_at DESC, record_id`, so recent trades per market are a single-partition read. `record_id` is the puller's deterministic hash, so re-inserting the same trade overwrites rather than duplicates.
- **`snapshots_by_market` (Cassandra)** — one YES-book snapshot per market per cycle, same layout. Not required by the scope above; drop it if the team doesn't want it.

## Writing to Cassandra (for `streaming/`)
Keyspace `polymarket`, table `trades_by_market`. Three columns are the primary key and must never be null:

| Column | Type | Notes |
|---|---|---|
| `market_id` | text | partition key |
| `traded_at` | timestamp | clustering key (newest first); UTC |
| `record_id` | text | clustering key; any unique id per trade (the puller uses a hash). Re-inserting the same key overwrites, so retries are safe |
| `condition_id`, `asset_id`, `outcome`, `side` | text | optional |
| `price`, `size` | decimal | optional; pass `Decimal` or numeric strings, not floats, to keep exact values |
| `proxy_wallet`, `transaction_hash` | text | optional |
| `collected_at` | timestamp | optional |
| `valid` | boolean | optional |
| `error`, `raw_trade` | text | optional (`raw_trade` = the original JSON as a string) |

Mapping from the current test message `{market_id, price, volume, timestamp}`: `traded_at` = `timestamp`, `size` = `volume`, and `record_id` = any unique string, e.g. a hash of `market_id|timestamp|price|volume`.

Smoke test (run after applying the schema):
```
docker compose exec cassandra cqlsh -e "INSERT INTO polymarket.trades_by_market (market_id, traded_at, record_id, price, size, side, valid) VALUES ('test-market', '2026-10-12 12:00:00+0000', 'test-1', 0.43, 12.5, 'BUY', true); SELECT market_id, traded_at, record_id, price, size FROM polymarket.trades_by_market WHERE market_id = 'test-market';"
```

Python (`pip install cassandra-driver`; port 9042 on localhost):
```python
from cassandra.cluster import Cluster
session = Cluster(["localhost"], port=9042).connect("polymarket")
insert = session.prepare(
    "INSERT INTO trades_by_market (market_id, traded_at, record_id, price, size) VALUES (?, ?, ?, ?, ?)")
# traded_at must be a datetime (UTC) or epoch-millisecond-compatible value, price/size Decimal
session.execute(insert, (market_id, traded_at, record_id, price, size))
```

## Open item: `markets.category` (proposal, not decided)
Gamma's API reference lists a structured `category` string on both events and markets, and events also carry structured `tags` (the puller already stores `tags`). If that holds on live data, NLP topic-clustering would duplicate it. The column is `category VARCHAR(100)`, filled from Gamma's `category`, falling back to the first tag; the full tag list is kept in `tags`.
This is still an OPEN decision for the team (architecture draft §8). Not yet checked: how often live `category` values are empty. The puller's registry does not currently save `category`; adding `"category": market.get("category") or event.get("category")` to `registry_entry()` would.
