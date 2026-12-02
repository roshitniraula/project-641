# spark-jobs

**Owner:** Roshit
**Role in pipeline:** batch job that turns raw trades into flagged anomalies — the project's machine-learning component (Spark MLlib). It runs on Hadoop: YARN schedules it and HDFS holds staging data and model output (decided 2026-10-09).

## Status
**Spark MLlib scorer:** `score_windows_spark.py`, run through `submit.sh` in the `polymarket-spark:dev` image (`docker/spark/Dockerfile`: Spark 3.5.0, Python 3.8, with the Cassandra connector and MySQL JDBC jars baked in). It runs in Spark local mode (`local[2]`), which is the platform's ML layer. Running it on YARN is a stretch goal (decision 2026-11-29 in `STATUS.md`). The pandas prototype `score_windows_local.py` stays as the reference and fallback, and both share `common.py`.

## Run the Spark scorer

```
docker compose build spark-scorer                       # once: builds polymarket-spark:dev
docker compose run --rm spark-scorer --dry-run          # last 24 h; prints elbow costs, k, top flags; writes nothing
docker compose run --rm spark-scorer                    # also writes MySQL and the model/features
docker compose run --rm spark-scorer --end 2026-10-22T21:00 --hours 24   # a fixed historical period
```

Options (the defaults match the pandas scorer): `--hours 24`, `--window-minutes 15`, `--threshold 2.0`, `--min-trades 3`, `--min-cluster-share 0.05` and `--seed 641`. `--k N` fixes k; leave it out and the elbow rule picks k over `--k-min 2`..`--k-max 8`. `--end YYYY-MM-DDTHH:MM` (UTC) sets the end of the period, and `--dump-json PATH` writes the parity file.

Each run that isn't a dry run:
- adds a row to MySQL `model_runs` (`running`, then `succeeded` or `failed`), after marking any `running` row a killed run left behind as `failed` (`abandoned: …`); the lock guarantees no other run is in progress
- replaces `flagged_windows` for the markets it scored **within its period** `[start, end)`; older flags stay. A window is flagged when its score is at least `--threshold` and it has at least `--min-trades` trades. Each row's `features` JSON includes `run_id`
- saves the K-means model to `MODEL_DIR/<run_id>` and every scored window (features, `cluster`, `anomaly_score`) as Parquet to `FEATURES_DIR/<run_id>`. By default these are `data/models/` and `data/features/`.

Exit codes: 0 succeeded, 1 failed (its `model_runs` row is set to `failed` with the error), 2 nothing to score (no trades, or no market with 8 active windows; nothing is written), 75 skipped because another scoring run holds `data/locks/scorer.lock`. On success the last line is `run <run_id> succeeded: engine=spark-local k=<k> windows=<n> flagged=<m>`. A run takes about 45–50 s on a 7 GB VM (45 s on the aarch64 demo VM, Dec 2). Trades are read with a `traded_at` range filter, so the connector can push the period down to Cassandra instead of reading the whole table.

**Elbow rule (deterministic):** fit `KMeans(k, seed, maxIter=100)` for each k in the range, then scale k and `trainingCost` to 0..1. Choose the k farthest from the straight line between the first and last points; on a tie, the smaller k wins. On the October data it chose k=5 (Oct 21–22, 8 markets) and k=4 (Oct 28, 6 markets).

**Rules that keep the job portable to YARN:** Python 3.8 syntax (`timezone.utc`, no `match`, no `X | Y` types), and no Python UDFs, `pandas_udf` or RDD lambdas, because YARN executors have no Python. Everything is DataFrame built-ins and `pyspark.ml`. Python runs only on the driver, which writes MySQL with SQLAlchemy.

**Parity with the pandas scorer** (`parity_check.py`: equal `windows_scored`, every feature within 1e-6; the top-20 overlap is information only, since k-means initialisation differs). With `--k 4`, checked 2026-12-02 (with `--min-trades 3`; on 2026-11-28, without the floor, it was 27 / 27 flagged, 17/20 and 23 / 23, 20/20):

| Period | Windows | Max feature difference | Flagged (Spark / pandas) | Top-20 overlap |
|---|---|---|---|---|
| `--end 2026-10-22T21:00 --hours 24` | 768 | 2.3e-14 | 21 / 21 | 19/20 |
| `--end 2026-10-29T00:00 --hours 17` | 408 | 1.4e-13 | 22 / 22 | 19/20 |

```
docker compose run --rm spark-scorer --dry-run --k 4 --end $END --hours 24 --dump-json data/parity_spark.json
docker compose run --rm scorer --dry-run --k 4 --end $END --hours 24 --dump-json data/parity_pandas.json
docker compose run --rm --entrypoint python scorer spark-jobs/parity_check.py data/parity_spark.json data/parity_pandas.json
```

**Known limitation: thin windows.** Every feature is z-scored against its own market's baseline. So in a quiet market, a window with one or two small trades can score above the threshold: one $100 trade in a market that barely trades looks unusual *for that market*. In the Oct 21–22 period, 15–20% of the top-20 flags were such windows. Scoring is deliberately unchanged, but since 2026-12-02 a window needs at least `--min-trades` (default 3) trades to be **flagged**, so these no longer reach the analysts' queue (Oct 21–22: 28 flags → 22). Windows with 3–4 small trades can still be flagged in very quiet markets; analysts dismiss them on the dashboard's Validation page.

**Login fix in `submit.sh`:** Compose runs the container as `${UID}:${GID}`, which has no passwd entry in the image. `submit.sh` repeats the image's libnss-wrapper workaround, with a fix: the image's version puts a `:` in the comment field, which shifts Java's `user.home` and makes `spark-submit` fail with "basedir must be absolute".

## Scheduled runs

The `scheduler` service (default stack, `restart: unless-stopped`) runs `scripts/schedule_scorer.sh`: after `SCHEDULER_INITIAL_DELAY_SECONDS` (120) it calls `spark-jobs/submit.sh --hours $SCORER_HOURS --threshold $SCORE_THRESHOLD --min-trades $SCORE_MIN_TRADES` every `SCORER_INTERVAL_MINUTES` (15), counted from the start of each run. submit.sh's lock keeps it to one run at a time, so a manual `spark-scorer` run during a scheduled one exits 75, and the other way round. A failed run never stops the loop. After each successful run it keeps only the newest `MODEL_KEEP_RUNS` (48) run directories under `data/models` and `data/features`. Each run logs one line:

```
scheduler: run finished status=<succeeded|nothing-to-score|skipped|failed> exit=<0|2|75|1> duration=<s>s next_in=<s>s
```

```
docker compose logs -f scheduler                 # watch it
docker compose stop scheduler                    # pause scheduled scoring (stops in under 5 s, even mid-run)
docker compose up -d scheduler                   # resume
SCORER_INTERVAL_MINUTES=5 docker compose up -d scheduler   # change the interval (or set it in .env)
```

## Scope
1. Pull recent trades from Cassandra; join market metadata from MySQL
2. Bucket trades into time windows per market (e.g. 15-min buckets)
3. Compute per-window features: trade count, volume, price volatility, largest-trade concentration, unique wallet count, volume z-scored against that market's own baseline
4. Run K-means (Spark MLlib), k chosen per run by the elbow rule (k=4–5 on the October data)
5. Score each window by distance to nearest centroid; flag windows above a threshold (e.g. 2 std devs)
6. Write flagged windows back to the MySQL `flagged_windows` table

## Notes
- Unit of analysis is the **market-time-window**, not individual trades or wallets — trade-level is too noisy, wallet-level too sparse.
- No labeled ground-truth dataset exists. Validation is: manual spot-check of top-flagged windows, and a face-validity check against a market with a known news-driven price swing. Do not claim precision/recall.
- K-means was chosen over Gaussian Mixture for interpretability in the pitch, not because it's strictly better — see [`docs/proposal/architecture-draft.pdf`](../docs/proposal/architecture-draft.pdf) §5 for the full reasoning.

## Local prototype (no Spark or Java)

[`score_windows_local.py`](score_windows_local.py) was the ML stage for Phase 1 and is now the reference for the Spark job. It reads trades from Cassandra and markets from MySQL, as the Spark job will. It builds 15-minute windows per market, computes the features above, and clusters them with K-means (fixed `--k`, default 4; the Spark job chooses k by the elbow rule). It then replaces `flagged_windows` for the markets it scored: the dashboard columns (`trade_count`, `volume`, `z_score_volume`) plus every feature and the window's cluster in `features` (JSON). Use `--dry-run` to print results without writing.

In the Docker pipeline (after the consumer has filled Cassandra):
```
docker compose run --rm scorer --dry-run
docker compose run --rm scorer
```

Without Docker, `--source files` reads the puller's files instead (`outbox/ready/` and `outbox/processed/`) and also upserts `markets`:
```
python -m pip install -r spark-jobs/requirements.txt
python scripts/pull_polymarket.py backfill --hours 24 --outdir data
python spark-jobs/score_windows_local.py --source files --data data --dry-run
```

Both sources give identical results on the same trades (checked 2026-10-22: 768 windows, 28 flagged). Trades are ordered by time, then `record_id`, so row order from either store doesn't change a window's first and last price.

Design choices to carry into the Spark job:
- **Per-market baselines.** Every activity and price feature is z-scored within its own market, not only volume. Otherwise a market near resolution, which always has jumpy prices, takes most of the flags.
- **Log transform.** Volume and trade count are log-transformed before the z-score, because they are heavy-tailed.
- **Minimum activity.** A market needs at least 8 windows with trades in the scored period to have a baseline. Thinner markets are skipped and logged.
- **Cluster-based scoring.** The score is the distance to the nearest *large* cluster (at least 5% of windows), as a z-score across all windows. With plain nearest-centroid distance, a burst big enough to form its own cluster scores near zero and is never flagged.

## Verify locally
Run the parity check above, then a real run, and confirm the new rows with `SELECT run_id, status, k, windows_flagged FROM model_runs ORDER BY started_at DESC LIMIT 1` and on the dashboard's Flagged windows page.

See [`docs/proposal/build-plan.docx`](../docs/proposal/build-plan.docx) for full task breakdown and reading list.
