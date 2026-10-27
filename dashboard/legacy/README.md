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

No runnable dashboard exists yet. When implementation lands, document its exact launch command and port here. Verification should include an empty-state check and a seeded `flagged_windows` row; the end-to-end pipeline check remains a separate integration milestone.

See [`docs/proposal/build-plan.docx`](../docs/proposal/build-plan.docx) for full task breakdown and reading list.
