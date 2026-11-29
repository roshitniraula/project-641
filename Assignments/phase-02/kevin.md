# Kevin: dashboard, end-to-end check, demo runbook and presentation lead

> **Update 2026-11-29:** read the README's ["Update 2026-11-29"](README.md#update-2026-11-29-read-this-first) first. It overrides this file where they differ: new dates and preconditions, Hadoop/YARN is a stretch goal, and Spark local mode is the ML layer.

**Owner:** Kevin (Kevin Osei-Onomah, GitHub `kevinonomah`). Area: `dashboard/`, end-to-end integration, the demo and the presentation.
**Tasks:** K1 and K2 (wave 1), K3 (wave 2), K4 (wave 3).
**Report log:** [`reports/kevin.md`](reports/kevin.md).

## Read first, in this order

1. [`AGENTS.md`](../../AGENTS.md), [`README.md`](README.md) in this folder, [`CONTRACTS.md`](CONTRACTS.md): §1, §2, §3, §4, §5 and §8 matter most here.
2. [`dashboard/README.md`](../../dashboard/README.md), then the code you'll extend:
   - `app.py`: page registration
   - `config.py`: the `Settings` dataclass; every setting comes from an environment variable
   - `db.py`: schema discovery, `table_stats`, queries
   - `sources.py`: the `Probe` dataclass, plus `probe_files`, `probe_kafka`, `probe_cassandra`
   - `state.py`: caching
   - `views/health.py`, `views/review.py`
   - `scripts/seed_dev_data.py`, `tests/test_db.py`
3. [`Assignments/business-requirements.md`](../business-requirements.md), for the stakeholders and KPIs the dashboard and the presentation must speak to.

## The problem

The dashboard is where every stakeholder meets the platform, and it's what the class sees in the 10-minute final presentation. Today it shows flagged windows and the Phase 1 stages (files, Kafka, Cassandra, MySQL). Phase 2 adds an ML layer (Spark MLlib on YARN), HDFS storage and scheduled runs. None of that is visible yet, so a grader can't tell that it exists.

Your job:
- Make the ML layer visible: a Model page reading the new `model_runs` table.
- Make every stage's health visible: HDFS, YARN, the latest model run and Kafka consumer lag, with graceful "not running" states on VMs without the Hadoop profile.
- Prove the whole pipeline end to end with a script.
- Write the demo runbook.
- Lead the presentation, in which every teammate presents their own component.

This covers the Final Presentation and Stakeholder Support rows (20 points each) and the "interfaces" course topic.

## Hard rules

- **You may edit:**
  - `dashboard/**`, `scripts/e2e_check.py` (new), `docs/demo-runbook.md` (new)
  - the root `README.md` "Current status" section (K3 only)
  - your own `dashboard` service block in `docker-compose.yml` (environment variables only)
  - your variables in `.env.example`
  - `Assignments/phase-02/deliverables/presentation*` (K4)
  - your report, and your rows in `STATUS.md`
- **Don't edit** `spark-jobs/`, `docker/`, `sql/`, `ingestion/`, `streaming/`, `scripts/pull_polymarket.py`, `docs/course/*` or `docs/proposal/*`.
- **Every new probe or page must degrade gracefully.** A missing table, an unreachable service or an absent profile shows a clear "not running" or "no runs yet" state, never a stack trace. The default 7 GB stack has no Hadoop.
- **No new heavy dependencies.** Use stdlib `urllib.request` (with a timeout) for the HDFS and YARN REST calls, so `dashboard/requirements.txt` doesn't change. Keep using `kafka-python` for lag.
- **Framing:** flags are "statistically unusual, worth review". No "fraud", "manipulation", "precision" or "recall" in UI text. No AI attribution. Never merge into `main`; Roshit reviews. Branch and PR mechanics: README "Branches and PRs".

---

## K1 (wave 1): Model page for scoring runs

**Branch:** `Phase2KevinK1`. **PR title:** `dashboard: Model page for scoring runs (K1)`.
**Precondition:** `sql/03_model_runs.sql` is on `origin/main` (A1 merged).

> **Heads-up (README "Known risks"):** the BRD promises the CRO and CFO monthly KPIs (flags reviewed within 24 h, triage hours, cost), and the dashboard only counts reviewed windows. Not in K1's scope; raise it with Roshit if you have room.

### Steps

1. **`config.py`:** add `model_runs_table` (environment variable `MODEL_RUNS_TABLE`, default `model_runs`). Add `MODEL_RUNS_TABLE=model_runs` to `.env.example`.
2. **`db.py`:** add `fetch_model_runs(engine, settings, limit=50) -> pd.DataFrame`.
   - It reads the CONTRACTS §5 columns, newest `started_at` first, and parses the `elbow` and `cluster_shares` JSON. It works on MySQL and SQLite.
   - If the table doesn't exist, it returns an empty frame with those columns instead of raising.
   - `table_stats` already counts every table. Make its "latest" column show the newest `started_at` for `model_runs`.
3. **`state.py`:** add a cached `model_runs()`, using the same TTL pattern as `flagged`.
4. **`views/model.py`,** registered in `app.py` as "Model", after "Flagged windows":
   - **KPI row:** last run status and its age; engine (`spark-local` or `spark-yarn`) and `spark_app_id`; chosen k and `k_source`; windows scored and flagged in the last run.
   - **Elbow chart** for the selected run (Plotly, from the `elbow` JSON). Mark the chosen k, and add one caption saying k is picked where the cost curve bends.
   - **Cluster shares bar chart.** Mark the clusters below 5% as "small: windows here are measured against the nearest large cluster".
   - **Run history table:** started, duration, status, engine, k, flagged, `model_path`, and `error` for failed runs. Add a selector to pick which run the charts show.
   - **Empty state:** "No scoring runs yet. Run `docker compose run --rm spark-scorer` or wait for the scheduler."
5. **Show `run_id` on flagged windows.** Today `db._expand_features` keeps only the known numeric feature keys and drops `features`, so `run_id` never reaches a view. Change it to also keep `run_id` as a string column (null when absent). Then show it in the market drill-down's window detail, with a hint to the Model page.
6. **Framing wording.** This is a rule from AGENTS.md: we don't claim precision or recall. The calculations stay; only the words change.
   - In `views/review.py`, rename every "precision" to **"reviewer agreement rate"**: the docstring, the section comment, the metric label, the caption and the Markdown export line.
   - Rename "Recall sanity check" in the docstring to "Known-event check".
   - Make the same change in the pages table in `dashboard/README.md`.
7. **`scripts/seed_dev_data.py`:** also seed 3 `model_runs` rows: 2 `succeeded` (one `spark-local`, one `spark-yarn`) and 1 `failed`, with realistic `elbow` and `cluster_shares` JSON.
   - Their `run_id`s start with `dev-` and are exactly 36 characters long. Put the first succeeded run's `run_id` into the `features` of a few seeded flagged windows.
   - `--remove` deletes them too.
   - **On MySQL, don't create `model_runs`.** `mysql-migrate` owns it, with its CHECK constraints. If it's missing, print a warning and skip the runs. Create it only on SQLite, with the CONTRACTS §5 columns.
   - **Store real JSON, not a quoted string.** Check with `SELECT JSON_TYPE(elbow) FROM model_runs WHERE run_id LIKE 'dev-%'`, which should print `ARRAY`. The existing seed's `features` handling is the thing to check.
8. **Tests.**
   - `tests/test_db.py`: add tests for `fetch_model_runs` covering a missing table (empty frame), JSON parsing and newest-first order, and for `run_id` surviving `_expand_features`. Use SQLite, as the existing tests do.
   - New `tests/test_pages.py`, using Streamlit's built-in `streamlit.testing.v1.AppTest` (in the image) so rendering is proven without a browser. Run `AppTest.from_file("views/model.py")` against a seeded SQLite `DATABASE_URL` and against an empty one. Assert no exception in either, and that the seeded run is shown and the empty state appears.
9. **`dashboard/README.md`:** add the Model page to the pages table.

### Acceptance

Run Python in the container (README rule 8): the host has no pytest or streamlit.

```
docker compose run --rm --no-deps -w /app/dashboard --entrypoint python dashboard -m pytest -q -p no:cacheprovider   # all pass, including test_pages.py
docker compose up -d && docker compose exec dashboard python dashboard/scripts/seed_dev_data.py
docker compose exec mysql sh -c 'mysql -uapp -p"$MYSQL_PASSWORD" polymarket -e "SELECT run_id, JSON_TYPE(elbow) FROM model_runs WHERE run_id LIKE \"dev-%\""'   # 3 rows, ARRAY
curl -fs http://localhost:8501/ >/dev/null && echo UP                        # UP
docker compose logs --since 2m dashboard | grep -ci traceback                # 0
grep -rniE "precision|recall|fraud|manipulat" dashboard/views/ dashboard/README.md | grep -vi "not evidence of manipulation" || echo CLEAN   # CLEAN
docker compose exec dashboard python dashboard/scripts/seed_dev_data.py --remove
```

`curl` only fetches the page shell, and Streamlit runs a page's code only when a browser opens it. That's why `test_pages.py` (AppTest) is the rendering proof. Add `Human check: open http://localhost:8501 → Model with seeded data and confirm the elbow chart marks k`.

**Done when** the tests (including AppTest for both the seeded and the empty database) pass, and the PR is open.

---

## K2 (wave 1): Health page for HDFS, YARN, model runs and consumer lag

**Branch:** `Phase2KevinK2`. **PR title:** `dashboard: HDFS, YARN, model-run and consumer-lag health (K2)`.
**Precondition:** `sql/03_model_runs.sql` is on `origin/main`. Hadoop doesn't need to exist yet: build the probes so they report "not running" without it, then verify them on a Hadoop machine after A2 merges if you can (otherwise record a `Human check:`).

### Steps

1. **`config.py`:** add `webhdfs_url` (`WEBHDFS_URL`, default `http://namenode:9870`), `yarn_rm_url` (`YARN_RM_URL`, default `http://resourcemanager:8088`), `kafka_consumer_group` (`KAFKA_CONSUMER_GROUP`, default `polymarket-sink`) and `scorer_interval_minutes` (`SCORER_INTERVAL_MINUTES`, default 15).
2. **`sources.py`:** add 3 probes returning `Probe`. A connection error or timeout (3 s) gives `reachable=False` with the summary "not running (opt-in `hadoop` profile)".
   - **`probe_hdfs`:**
     - GET `{webhdfs}/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState`, giving capacity used/total, live DataNodes and total files.
     - GET `{webhdfs}/webhdfs/v1/polymarket?op=LISTSTATUS&user.name=root`, giving which of `raw`, `features` and `models` exist.
     - `ok` means at least 1 live DataNode and all 3 directories present.
   - **`probe_yarn`:**
     - GET `{rm}/ws/v1/cluster/metrics` for active nodes and available memory.
     - GET `{rm}/ws/v1/cluster/apps?applicationTypes=SPARK&limit=5` for the last 5 Spark apps (id, state, finalStatus, elapsed time).
     - `ok` means at least 1 active node.
   - **`probe_consumer_lag`:** with kafka-python, read the committed offsets of `kafka_consumer_group` for the 3 topics, and the end offsets. The image has kafka-python **3.0.11**, where the admin method is `KafkaAdminClient.list_group_offsets` (there's no `list_consumer_group_offsets`). Check its signature first with `docker compose run --rm --no-deps --entrypoint python dashboard -c "from kafka import KafkaAdminClient as A; help(A.list_group_offsets)"`. End offsets come from `KafkaConsumer.end_offsets`, as `probe_kafka` already does.
     - The summary is "lag N messages", per topic in detail.
     - `ok` when total lag is under 1,000.
     - If the group has no offsets yet, say so.
3. **`views/health.py`:** extend the stage table to this order:
   - 0 Puller files
   - 1 Kafka
   - 1b Consumer lag
   - 2 Cassandra
   - 3 MySQL
   - 4 Spark model runs, from `model_runs`: the last run's status, engine and age. 🟢 if the last succeeded run is less than 2 × `scorer_interval_minutes` old. ⚪ "no runs yet" if the table is empty or missing. 🔴 otherwise.
   - 5 HDFS
   - 6 YARN

   Add an expander with the YARN apps table and the HDFS detail. Absent Hadoop shows "⚪ Not running", not "🔴 Problem".
4. **`docker-compose.yml`:** don't give `dashboard` its own `environment:`, because that wipes the shared settings (CONTRACTS §1 "Environment"). Add `WEBHDFS_URL`, `YARN_RM_URL`, `KAFKA_CONSUMER_GROUP` and `SCORER_INTERVAL_MINUTES` as `${VAR:-default}` lines in the shared `x-python.environment` block, skipping any that S1, S3 or A2 already added. Add them to `.env.example` only if they aren't there; on a merge conflict, keep both sides. Check with `docker compose config dashboard | grep -E 'WEBHDFS_URL|MYSQL_HOST'`.
5. **Tests:** add unit tests for the 3 probes with `urllib` / kafka monkeypatched: reachable and OK, reachable and failing, unreachable.

### Acceptance

```
docker compose run --rm --no-deps -w /app/dashboard --entrypoint python dashboard -m pytest -q -p no:cacheprovider   # all pass
docker compose up -d                                                # default stack, no Hadoop
docker compose restart dashboard && sleep 15 && curl -fs http://localhost:8501/ >/dev/null && echo UP
docker compose logs --since 1m dashboard | grep -ci traceback       # 0
```

Add an AppTest for `views/health.py` with the probes monkeypatched to "unreachable", and assert the HDFS and YARN rows read "⚪ Not running". Add `Human check: open the Pipeline health page and confirm HDFS and YARN show ⚪ Not running and Consumer lag shows a number`. With the Hadoop profile up, on the demo VM or in lean mode: HDFS and YARN show 🟢 and the YARN table lists Spark apps. If you can't test with Hadoop yet, write a `Human check:` line for the K3 run.

**Done when** the tests pass, the page degrades cleanly without Hadoop, and the PR is open.

---

## K3 (wave 2): End-to-end check and demo runbook

**Branch:** `Phase2KevinK3`. **PR title:** `dashboard: end-to-end check and demo runbook (K3)`.
**Precondition:** `spark-jobs/submit.sh` and `docker/hadoop/compose.hadoop.yml` are on `origin/main`. Run the final checks on the demo VM (≥10 GB; see the README's Open items for which VM).

> **Heads-up (README "Known risks"):** the demo VM isn't named yet, and K3 has no 7 GB fallback. If no ≥10 GB VM exists, report `blocked` and ask Roshit before improvising one.

### Steps

1. **`scripts/e2e_check.py`** (Python 3.11, run in the Python image):
   - It traces **one real trade** through every stage and prints one line per stage, `PASS` / `FAIL` / `SKIP`, with evidence:
     1. **file:** the newest `trades_*.jsonl` in `data/outbox/processed/`; pick its first valid record (`market_id`, `record_id`, `source_timestamp_s`).
     2. **kafka:** the `polymarket-trades` end offsets are above 0, and the `polymarket-sink` lag is 0 or falling (sample twice, 10 s apart).
     3. **cassandra:** `SELECT record_id FROM trades_by_market WHERE market_id=? AND traded_at=? AND record_id=?` returns the row.
     4. **mysql markets:** the market row exists, with `rules_text` not null. That's the unstructured data.
     5. **model run:** the latest `model_runs` row with `status='succeeded'` started after the trade's timestamp; print its engine and k. If none has yet, say so and print the command to run one.
     6. **flags:** the 15-minute window containing the trade, and whether it was flagged (with its score) or not. Both outcomes are a PASS; a FAIL is a query error only.
     7. **hdfs:** if `WEBHDFS_URL` is reachable, the trade's file exists under `/polymarket/raw/dt=*/`; otherwise SKIP.
   - Exit 0 when nothing is FAIL.
   - Flags: `--market-id` and `--record-id` pick a specific trade, which is useful in the demo.
2. **`docs/demo-runbook.md`,** written for the demo VM:
   - **Prerequisites:** RAM, images pulled, `.env` lines (`COMPOSE_PROFILES=hadoop`, `SPARK_MASTER=yarn`, `MODEL_DIR`, `FEATURES_DIR`; see CONTRACTS §2).
   - **T-60 min:** `docker compose up -d --build`, a health page check, and the first scheduled run (or one manual `spark-scorer` run).
   - **The 3-minute live demo path,** step by step, with the exact clicks and commands:
     - health page (all stages)
     - a flagged window → drill-down → raw trades from Cassandra → rules text
     - Model page (elbow, k)
     - the YARN UI with the Spark app
     - HDFS directories
     - `python scripts/e2e_check.py` output
   - **Fallbacks:** if YARN fails, set `SPARK_MASTER=local[2]` and run `spark-scorer`. If Polymarket is down, the backfilled data is already in Cassandra. If the VM dies, use the screenshots and screen recording (K4).
   - **Shutdown:** without `-v`.
3. **Root `README.md`:** rewrite the "Current status" section (Phase 2: what runs, the profiles, and links to `Assignments/phase-02/`, the runbook and `docs/hadoop-setup.md`). Fix the architecture block so it shows the file stage, the 3 topics, Spark on YARN as opt-in with local mode as the default, and the scheduler. Keep the framing paragraph.

### Acceptance (on the demo VM, full stack with the Hadoop profile)

```
docker compose up -d && sleep 300 && docker compose ps -a         # all healthy; one-shots Exited (0)
docker compose run --rm --no-deps --entrypoint python dashboard scripts/e2e_check.py   # 7 lines, none FAIL; exit 0
docker compose stop scheduler && SPARK_MASTER='local[2]' MODEL_DIR=file:///app/data/models FEATURES_DIR=file:///app/data/features docker compose run --rm spark-scorer && docker compose start scheduler   # the fallback works: engine=spark-local
```

Then follow the runbook's live demo path start to finish. Paste the timings and any step that didn't work into your report, and fix the runbook.

**Done when** `e2e_check.py` passes on the demo VM, the runbook has been walked through once with no gaps, and the PR is open.

---

## K4 (wave 3): Final presentation outline and demo script

**Branch:** `Phase2KevinK4`. **PR title:** `docs: final presentation outline and demo script (K4)`.
**Precondition:** `docs/demo-runbook.md` is on `origin/main` (K3 merged).

> **Heads-up (README "Known risks"):** the deck (step 5) is optional here, but the presentation is worth 20 points. Agree with the team who builds the slides and by when. The Phase 1 question-storm notes haven't been located; ask Roshit.

### Steps

1. **`Assignments/phase-02/deliverables/presentation-outline.md`:** 10 minutes, 9–11 slides, with timing and **speaker** per slide. Every teammate presents the component they built, because the brief says all members must be able to speak to technical details. Suggested order:
   1. The problem and who it serves (Roshit, BRD §1–2)
   2. Stakeholders (Roshit)
   3. Architecture (Alvin, A3 diagram)
   4. Ingestion and streaming (Slava)
   5. Storage: MySQL, Cassandra, HDFS (Alvin)
   6. The ML layer: features, elbow, scoring, YARN (Roshit)
   7. Live demo (Kevin)
   8. Value: ROI and KPIs (Roshit)
   9. What we learned (Slava, from the debrief)
   10. Questions

   Map each slide to the rubric row it earns.
2. **`presentation-demo-script.md`:** the 3-minute live demo, word for word, with the exact click path from the runbook and a backup line for each step ("if this doesn't load, show screenshot N").
3. **Backup material:** list the screenshots to capture on the demo VM: each dashboard page, the YARN UI with a FINISHED Spark app, HDFS `/polymarket`, and the `e2e_check.py` output. Note "record a 3-minute screen capture of the demo path on Dec 1" as a `Human check:`.
4. **Q&A prep:** 10 likely questions with 2-line answers, built from the Phase 1 question storm notes if they exist (ask in your report if you can't find them). Examples:
   - Why Kafka at this volume?
   - Why K-means?
   - How do you validate without labels?
   - What does a flag mean for an analyst?
   - Why is Hadoop opt-in?
   - What happens when Cassandra goes down?
5. **Optional deck:** generate `presentation.pptx` from the outline with python-pptx, run in a container instead of a venv (the host's Python 3.14 has no `venv`/`ensurepip`): `docker compose run --rm --no-deps --entrypoint sh puller -c "pip install --user -q python-pptx && python <your-script>.py"` (HOME is `/tmp` there, so `--user` works). Mark it "draft; teammates polish in PowerPoint or Google Slides".
6. **Dry run, Dec 1:** add a `Human check:` asking the team to rehearse once with a timer and paste the per-section times into your report.

**Done when** the outline, demo script and Q&A are committed, every teammate has at least one speaking section, and the PR is open.
