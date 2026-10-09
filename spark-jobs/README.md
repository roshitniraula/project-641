# spark-jobs

**Owner:** Roshit
**Role in pipeline:** batch job that turns raw trades into flagged anomalies — the project's machine-learning component (Spark MLlib). It runs on Hadoop: YARN schedules it and HDFS holds staging data and model output (decided 2026-10-09).

## Status
The Spark job is not implemented yet. A local pandas/numpy prototype of the same logic, `score_windows_local.py`, runs today on the data puller's files and feeds the dashboard (see below).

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

## Local prototype (no Spark, Java or Cassandra)

[`score_windows_local.py`](score_windows_local.py) reads the puller's JSONL files in place of Cassandra. It builds 15-minute windows per market and computes the features above. It clusters them with K-means (k=4; the final k is still OPEN) and writes `markets` and `flagged_windows` to MySQL with the dashboard's `MYSQL_*` settings. Use `--dry-run` to print results without writing.

```
python -m pip install -r spark-jobs/requirements.txt
python scripts/pull_polymarket.py backfill --hours 24 --outdir data
python spark-jobs/score_windows_local.py --data data --dry-run
python spark-jobs/score_windows_local.py --data data
```

Design choices to carry into the Spark job:
- **Per-market baselines.** Every activity and price feature is z-scored within its own market, not only volume. Otherwise a market near resolution, which always has jumpy prices, takes most of the flags.
- **Log transform.** Volume and trade count are log-transformed before the z-score, because they are heavy-tailed.
- **Minimum activity.** A market needs at least 8 windows with trades in the scored period to have a baseline. Thinner markets are skipped and logged.
- **Cluster-based scoring.** The score is the distance to the nearest *large* cluster (at least 5% of windows), as a z-score across all windows. With plain nearest-centroid distance, a burst big enough to form its own cluster scores near zero and is never flagged.

## Verify locally
Run the batch job against a handful of manually-inserted sample trades and confirm rows appear in `flagged_windows` with a sensible anomaly score. Doesn't require real Gamma data yet.

See [`docs/proposal/build-plan.docx`](../docs/proposal/build-plan.docx) for full task breakdown and reading list.
