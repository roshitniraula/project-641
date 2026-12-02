# Demo runbook (Phase 2, Dec 2)

For whoever drives the live demo on the demo VM (Roshit's VM, Spark local mode; see `Assignments/phase-02/README.md`, update 2026-11-29). Every command runs from the repo root. Timings were measured on a 7 GB, 3-CPU x86_64 VM on Dec 1 and re-measured on the demo VM itself (aarch64, 4 vCPU, 7.2 GB + 4 GB swap) on Dec 2; where they differ, the Dec 2 figure is given.

The demo uses **fresh live trades**. Data API v2 trades flow again (S0), so the trade we trace and the windows we score are from the last 24 hours, not the October backfill. The backfill is only a fallback.

A flag means a window's trading is **statistically unusual and worth a closer look**. Never say "fraud" or "manipulation" on stage.

## Prerequisites (do these the day before)

- **RAM:** the demo VM has 7.2 GB and **needs its 4 GB swapfile** (`swapon --show` lists `/swapfile`; it's in `/etc/fstab`). Measured Dec 2 during a scheduled Spark run with a browser loading the dashboard: at least 1.7 GB of RAM still available, up to 767 MB of swap used, scheduler peak 971 MiB of its 1.5 GiB cap, no container OOM-killed. Before going on stage, close everything except the browser and one terminal (file manager, extra terminals, editors, Claude Code).
- **Code on the demo VM:** everything is on `main` as of Dec 2 (S0–S3, A1, R1, K1–K4). `git checkout main && git pull`. The containers mount the repo folder, so don't switch branches in it while the stack runs.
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
| 2 | `docker compose ps -a` | `puller`, `loader`, `consumer`, `dashboard`, `scheduler` Up; no `Restarting` | — |
| 3 | `docker compose logs --since 2m puller \| grep "INFO cycle"` | `N/10 snapshots valid; K new trades`, **no** `HTTP 410` | — |
| 4 | Top up the last 24 h of trades (S2 keeps 10 trading markets; Dec 2: `rotation: added 7 market(s)`, `10/10 snapshots valid`): `docker compose run --rm --no-deps --entrypoint python puller scripts/pull_polymarket.py backfill --hours 24 --outdir data` | `backfill …: N trades -> data/outbox/ready/…` (892 on Dec 1, 3,074 on Dec 2); the consumer logs `wrote … trades` within a minute. Duplicates are skipped (same `record_id`) | < 1 min |
| 5 | Scoring is automatic: the `scheduler` runs every 15 min (S3; first run 2 min after `up`). At T-15, check `docker compose logs --tail 3 scheduler` (or the Model page) shows a `status=succeeded` run under 15 min old. Only if not: `docker compose run --rm --no-deps spark-scorer` (**always `--no-deps`** while the stack is up; without it Compose may recreate the stores). | `scheduler: run finished status=succeeded exit=0 duration=…s` (Dec 2: k=4, 864 windows, 16 flagged). A manual run during a scheduled one prints `skipped: …` and exits 75: just wait | 35–60 s per run on the demo VM |
| 6 | `docker compose run --rm --no-deps --entrypoint python dashboard scripts/e2e_check.py --flagged` | 7 lines, none FAIL, `RESULT: PASS`, exit 0; HDFS is SKIP (Dec 2: `RESULT: PASS (6 pass, 0 fail, 1 skip)`, top flag score 11.53) | about 10 s |
| 7 | Open http://localhost:8501 → **Pipeline health** | stages 0–4 🟢; 5 HDFS and 6 YARN ⚪ Not running (expected) | — |

**After a reboot** the whole stack comes back by itself (every long-running service, including the stores, is `restart: unless-stopped`); give Cassandra about a minute, then start at step 2.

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

**Likely question on a small flag:** a window needs at least 3 trades to be flagged (`SCORE_MIN_TRADES`, since Dec 2; scoring is unchanged), but a 3–5 trade window in a very quiet market can still rank high (Dec 2: #2 had 3 trades, $15). Say: "it's unusual relative to that market's own baseline; the trade floor and threshold are compliance settings, and an analyst would look and likely dismiss it."

## Fallbacks

| If… | Do this |
|---|---|
| The **Spark run fails** or is slow | Re-run once: `docker compose run --rm --no-deps spark-scorer`. If it fails again, show the previous successful run on the **Model** page (run history). With the scheduler running: `docker compose stop scheduler` first, then `start` it again afterwards. |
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
