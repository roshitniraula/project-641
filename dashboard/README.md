# dashboard

**Owner:** Kevin
**Role in pipeline:** reads the `flagged_windows` table from MySQL and renders it for review; also owns end-to-end integration testing across the whole pipeline.

## Status
Implementing (Phase 1 scaffold & mock integration).

## Scope
- Simple stack (Streamlit or Flask) — doesn't need to be production-polished
- Connect to MySQL, read `flagged_windows`
- Table/list view: market name, window time, anomaly score, sorted by score
- End-to-end test: confirm a message published by the Kafka producer eventually shows up as a flagged row here
- Own the validation write-up (spot-checks, face-validity check) — see [`spark-jobs/README.md`](../spark-jobs/README.md)

## Verify locally

Run the Streamlit server:

```bash
streamlit run dashboard/app.py
```

The app serves the custom UI from `dashboard/dist` via `components.declare_component("polymarket_anomaly_monitor", path=dist_dir)` and connects to the MySQL `flagged_windows` table (with built-in fallback to seeded surveillance test cases when the database container is offline).

See [`docs/proposal/build-plan.docx`](../docs/proposal/build-plan.docx) for full task breakdown and reading list.
