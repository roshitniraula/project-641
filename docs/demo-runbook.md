# Demo runbook (Phase 2, Dec 2)

For whoever drives the live demo on the demo VM (Roshit's VM, Spark local mode; see `Assignments/phase-02/README.md`, update 2026-11-29). Every command runs from the repo root. Timings were measured on a 7 GB, 3-CPU x86_64 VM on Dec 1. The demo VM is aarch64, so re-time T-60 there during the dry run.

The demo uses **fresh live trades**. Data API v2 trades flow again (S0), so the trade we trace and the windows we score are from the last 24 hours, not the October backfill. The backfill is only a fallback.

A flag means a window's trading is **statistically unusual and worth a closer look**. Never say "fraud" or "manipulation" on stage.

## Prerequisites (do these the day before)

- **RAM:** at least 7 GB free for the default stack. `free -g`: the stack uses about 4 GB, and a Spark run adds up to 1.5 GB (`mem_limit: 1500m`).
- **Code on the demo VM** includes S0 (Data API v2 trades), A1 (`model_runs` + `mysql-migrate`), R1 (`spark-scorer`), K1/K2 (Model and health pages) and S1 (consumer retries). Merged to `main` is best; otherwise check out the branch that merges them (`Phase2KevinK3` does).
- **Images built**, so nothing downloads on stage:
  ```
  docker compose build                              # polymarket-python:dev
  docker compose --profile jobs build spark-scorer  # polymarket-spark:dev (about 2–3 min the first time)
  ```
- **`.env`:** copy `.env.example` if you have no `.env`. Local mode needs no Hadoop lines; the defaults are `SPARK_MASTER=local[2]`, `MODEL_DIR=file:///app/data/models` and `FEATURES_DIR=file:///app/data/features`. Don't set `COMPOSE_PROFILES=hadoop` or `SPARK_MASTER=yarn` unless the stretch goal happened (see "Stretch: YARN" below).
- **No sample data:** `docker compose exec dashboard python dashboard/scripts/seed_dev_data.py --remove`. The `dev-` rows would show up next to real flags.
- **Screenshots and a screen recording** of the whole live path, made during the dry run (K4). They are the last fallback.

## T-60 min: bring it up and score fresh data

| Step | Command / action | Expect | Time (Dec 1) |
|---|---|---|---|
| 1 | `docker compose up -d` | stores healthy; `mysql-migrate`, `kafka-init`, `cassandra-init` Exited (0) | 2–3 min from cold |
| 2 | `docker compose ps -a` | `puller`, `loader`, `consumer`, `dashboard` Up; no `Restarting` | — |
| 3 | `docker compose logs --since 2m puller \| grep "INFO cycle"` | `N/10 snapshots valid; K new trades`, **no** `HTTP 410` | — |
| 4 | Top up the last 24 h of trades (only 2–3 tracked markets still trade until S2 merges): `docker compose run --rm --no-deps --entrypoint python puller scripts/pull_polymarket.py backfill --hours 24 --outdir data` | `backfill …: N trades -> data/outbox/ready/…` (892 on Dec 1); the consumer logs `wrote … trades` within a minute. Duplicates are skipped (same `record_id`) | < 1 min |
| 5 | **At T-15, not earlier** (until the scheduler exists): score with `docker compose run --rm spark-scorer`. The health page's Spark row is 🟢 only while the last success is under 30 min old (2 × `SCORER_INTERVAL_MINUTES`); a T-60 run shows 🔴 on stage. | ends with `run <uuid> succeeded: engine=spark-local k=… windows=… flagged=…` (Dec 1: k=4, 192 windows, 3 flagged) | about 3 min |
| 6 | `docker compose run --rm --no-deps --entrypoint python dashboard scripts/e2e_check.py --flagged` | 7 lines, none FAIL, `RESULT: PASS`, exit 0; HDFS is SKIP | about 10 s |
| 7 | Open http://localhost:8501 → **Pipeline health** | stages 0–4 🟢; 5 HDFS and 6 YARN ⚪ Not running (expected) | — |

If the scheduler (S3) has merged, it scores every 15 min by itself; step 5 is then optional, and the Model page shows the scheduled runs.

**Dec 1 browser walk-through** (Chromium, 1440×900, this VM; machine time only, excluding talking): Pipeline health 14 s to fully render on first load · Flagged windows → row → Open drill-down 22 s · Fetch raw trades + rules text 4 s · Model page 10 s · `e2e_check.py --flagged` 7 s. Open every page once before going on stage so the first load isn't on stage.

**Keep a terminal open** at the repo root for the e2e check, with the font enlarged. Before going on stage, set the dashboard sidebar to **Time range: Last 24 hours**.

## The 3-minute live path

| # | Time | Do this | Say this (short) |
|---|---|---|---|
| 1 | 0:00–0:30 | Sidebar → **Pipeline health**. Point at the stage table top to bottom. | "Every stage, live: puller files, Kafka and its consumer lag, Cassandra, MySQL, the Spark model runs. Hadoop is an opt-in profile, so it shows not running here." |
| 2 | 0:30–1:15 | Sidebar → **Flagged windows**. Click the top row of *Highest-scoring windows* → **Open drill-down →**. | "These are 15-minute windows from the last day that the model found statistically unusual." |
| 3 | 1:15–1:45 | On **Market drill-down**: point at *What made this window unusual* and *Window details* (`run_id`). Click **Fetch raw trades from Cassandra**. Open the expander **Market rules / description (unstructured text)**. | "These are the raw trades behind the flag, straight from Cassandra, and the market's rules text from MySQL, our unstructured data." |
| 4 | 1:45–2:20 | Sidebar → **Model**. Point at the KPI row, then the elbow chart (chosen k marked), then cluster shares. | "Spark MLlib K-means. k is picked where the cost curve bends. Each run is recorded with its engine, k and how many windows it flagged." |
| 5 | 2:20–3:00 | Terminal: `docker compose run --rm --no-deps --entrypoint python dashboard scripts/e2e_check.py --flagged` | "One real trade from today, traced through every stage: file, Kafka, Cassandra, MySQL, the model run, and the flagged window it landed in." |

Steps 4–5 of the original plan (YARN UI, HDFS directories) apply only if the stretch goal happened.

**Likely question on the top flag:** windows with only 1–2 trades can score high (Dec 1's top flag had 2 trades). That's a documented limitation of the K-means distance score, not a bug. Say: "it's unusual relative to that market's normal pattern; an analyst would look and likely dismiss it."

## Fallbacks

| If… | Do this |
|---|---|
| The **Spark run fails** or is slow | Re-run once: `docker compose run --rm spark-scorer`. If it fails again, show the previous successful run on the **Model** page (run history). With the scheduler running: `docker compose stop scheduler` first, then `start` it again afterwards. |
| **Exit 75** from `spark-scorer` | Another run holds the lock (`data/locks`). Wait for it, or show its result. |
| **Exit 2** from `spark-scorer` | No trades in the scored period. Run step 4 (backfill), then score again. |
| **Polymarket is down** / the puller logs errors | Nothing to fix live: the trades already backfilled in step 4 are in Cassandra and scored. Trace with `e2e_check.py --flagged`. |
| A **page shows an error** | Sidebar → **Refresh data**, or `docker compose restart dashboard` (15 s). |
| The **consumer restarts** | `docker compose logs --tail 20 consumer`. With S1 it waits for the stores (`store not ready`) instead of crash-looping; give it 30 s. |
| **Stretch: YARN** (only with an Intel/AMD VM with ≥10 GB) | `.env`: `COMPOSE_PROFILES=hadoop`, `SPARK_MASTER=yarn`, `MODEL_DIR=hdfs:///polymarket/models`, `FEATURES_DIR=hdfs:///polymarket/features`. If YARN fails on stage: `SPARK_MASTER='local[2]' MODEL_DIR=file:///app/data/models FEATURES_DIR=file:///app/data/features docker compose run --rm spark-scorer`. |
| **The VM dies** | Play the screen recording and walk through the screenshots (K4 list). |

## Shutdown

```
docker compose stop          # or: docker compose down   (never -v: it deletes the Cassandra, MySQL and Kafka data)
```
