# dashboard

**Owner:** Kevin
**Role in pipeline:** reads the pipeline's stores and renders them for review; also owns end-to-end integration testing across the whole pipeline.

## Status
Implemented (Phase 1). Kevin's Streamlit app (PR #4) is extended with tabs that show every stage of the pipeline.

| Tab | Reads | Shows |
|---|---|---|
| Flagged windows | MySQL `flagged_windows` ⋈ `markets` | Flags ranked by score (slider threshold, default 2.0). For a chosen flag: its model features and the market's rules text |
| Pipeline | puller files, Kafka, Cassandra, MySQL | One count per stage in data-flow order, plus per-market row counts and newest timestamps from Cassandra |
| Live trades | Cassandra `trades_by_market` | The newest 50 trades for a chosen market, for tracing a flag back to raw trades |
| Markets & rules | MySQL `markets` | Structured metadata next to each market's free-text rules (the unstructured data) |

Each tab works on its own: if Kafka or Cassandra isn't reachable (e.g. the no-Docker local demo), that tab shows a warning and the rest still render.

Copy follows the project framing: a flag is "worth a closer look", never evidence of manipulation.

## Run

In Docker (the `dashboard` service starts with `docker compose up -d`): open http://localhost:8501.

Without Docker (reads `MYSQL_*`, `CASSANDRA_*`, `KAFKA_*`, `DATA_DIR`, defaulting to localhost):
```
python -m pip install -r dashboard/requirements.txt
streamlit run dashboard/app.py
```

## Verify locally
- **Empty state:** with an empty `flagged_windows`, the Flagged windows tab shows "No flagged windows found…".
- **Seeded rows:** load `dashboard/mock_seed.sql` (after `sql/01_markets.sql` and `sql/02_flagged_windows.sql`); both demo rows appear.
- **End to end:** with the full stack up and the scorer run, every Pipeline count is non-zero. Pick a flagged window, then open Live trades for that market and find trades in the window's 15 minutes.
