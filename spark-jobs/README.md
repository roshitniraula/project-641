# spark-jobs

**Owner:** Roshit
**Role in pipeline:** batch job that turns raw trades into flagged anomalies — the project's machine-learning component (Spark MLlib).

## Status
Not yet implemented (Phase 1 scaffold).

## Scope
1. Pull recent trades from Cassandra; join market metadata from MySQL
2. Bucket trades into time windows per market (e.g. 15-min buckets)
3. Compute per-window features: trade count, volume, price volatility, largest-trade concentration, unique wallet count, volume z-scored against that market's own baseline
4. Run K-means (Spark MLlib), k chosen via elbow method (~4-6 clusters expected)
5. Score each window by distance to nearest centroid; flag windows above a threshold (e.g. 2 std devs)
6. Write flagged windows back to the MySQL `flagged_windows` table

## Notes
- Unit of analysis is the **market-time-window**, not individual trades or wallets — trade-level is too noisy, wallet-level too sparse.
- No labeled ground-truth dataset exists. Validation is: manual spot-check of top-flagged windows, and a face-validity check against a market with a known news-driven price swing. Do not claim precision/recall.
- K-means was chosen over Gaussian Mixture for interpretability in the pitch, not because it's strictly better — see [`docs/proposal/architecture-draft.pdf`](../docs/proposal/architecture-draft.pdf) §5 for the full reasoning.

## Verify locally
Run the batch job against a handful of manually-inserted sample trades and confirm rows appear in `flagged_windows` with a sensible anomaly score. Doesn't require real Gamma data yet.

See [`docs/proposal/build-plan.docx`](../docs/proposal/build-plan.docx) for full task breakdown and reading list.
