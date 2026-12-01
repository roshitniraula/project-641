# Kevin: Phase 2 report log

Append one entry per agent turn, newest at the bottom, then commit it together with that turn's work. The format and rules are in [`../README.md`](../README.md#reporting-after-every-turn-write-a-report-entry-and-commit). The brief is [`../kevin.md`](../kevin.md).

<!-- Example:
### 2026-11-20 14:05 CT · K1 · in progress
- Did: …
- Verified: `command` → key output line
- Files: …
- Next: …
- Contract questions / blockers: none
-->

### 2026-12-01 08:50 CT · K1 · in progress (acceptance passes; PR waits for A1)
- Did: Model page (`views/model.py`: latest-run KPIs, elbow curve with chosen k, cluster shares with the <5% "small" note, run history with run selector, empty state); `db.fetch_model_runs` (newest first, JSON parsed, empty frame when the table is missing); `table_stats` shows the newest `started_at` for `model_runs`; cached `state.model_runs()`; `MODEL_RUNS_TABLE` setting; `run_id` kept by `_expand_features` and shown in the drill-down's Window details with a hint to the Model page; "precision" → "reviewer agreement rate" and "Recall sanity check" → "Known-event check" in `views/review.py` and `dashboard/README.md`; seed script adds 3 `model_runs` rows (`dev-` + 32 hex = 36 chars; 2 succeeded spark-local/spark-yarn, 1 failed) and tags 7 seeded windows with the first run's `run_id`.
- Found and fixed: the seed inserted `json.dumps(...)` strings into MySQL `JSON` columns through a reflected table, so SQLAlchemy encoded them a second time (stored as a quoted string). It now passes dicts/lists to JSON columns and serialises only for Text columns: `JSON_TYPE(features)` is `OBJECT`.
- Deviation (agreed with my human): A1 (`sql/03_model_runs.sql`) isn't on `origin/main` yet, only on `origin/Phase2AlvinA1` (no PR opened). To save a day before the Dec 2 deadline, this branch merges `origin/Phase2AlvinA1` on top of `17NovPhase2Reqs` + `main`. The PR opens once A1 merges; the A1 commits then drop out of the diff.
- Stack: Kafka, Cassandra and MySQL had been Exited (255) for 3 weeks on this VM (consumer crash-looping on `UnresolvableContactPoints`); `docker compose up -d` brought everything up healthy and `mysql-migrate` printed `applied /sql/03_model_runs.sql`.
- Verified:
  - `docker compose run --rm --no-deps -w /app/dashboard --entrypoint python dashboard -m pytest -q -p no:cacheprovider` → `11 passed` (incl. `test_pages.py`: Model page seeded + empty via AppTest)
  - `docker compose exec dashboard python dashboard/scripts/seed_dev_data.py` → `inserted 6 markets and 51 flagged windows` / `inserted 3 model runs (run_id 'dev-*').`
  - `… mysql … SELECT run_id, JSON_TYPE(elbow) FROM model_runs WHERE run_id LIKE "dev-%"` → 3 rows, all `ARRAY`
  - `curl -fs http://localhost:8501/ >/dev/null && echo UP` → `UP`
  - `docker compose logs --since 2m dashboard | grep -ci traceback` → `0`
  - `grep -rniE "precision|recall|fraud|manipulat" dashboard/views/ dashboard/README.md | grep -vi "not evidence of manipulation" || echo CLEAN` → `CLEAN`
  - Extra: AppTest of every page (model, market, review, overview, health) against the seeded MySQL → no exception; Model KPIs `Status=🟢 succeeded, Engine=spark-local, Chosen k=4, Windows flagged=23`
- Human check: open http://localhost:8501 → Model with seeded data and confirm the elbow chart marks k.
- Files: `dashboard/{app,charts,config,db,state}.py`, `dashboard/views/{model,market,review}.py`, `dashboard/scripts/seed_dev_data.py`, `dashboard/tests/{test_db,test_pages}.py`, `dashboard/README.md`, `.env.example`, `STATUS.md`, this report
- Next: K2 on `Phase2KevinK2`; open the K1 PR when A1 is on `origin/main`. Seed rows left in MySQL for the human check (`--remove` cleans them).
- Contract questions / blockers: A1 has no PR yet (Alvin), so K1 can't open its PR against `main` cleanly. Machine (README update item 4): 7 GB RAM, 3 CPUs, x86_64.

### 2026-12-01 08:53 CT · K2 · in progress (acceptance passes; PR waits for A1)
- Did: settings `WEBHDFS_URL`, `YARN_RM_URL`, `KAFKA_CONSUMER_GROUP`, `SCORER_INTERVAL_MINUTES` (+ the 3 topic names); probes `probe_hdfs` (NameNode JMX + LISTSTATUS of /polymarket), `probe_yarn` (cluster metrics + last 5 SPARK apps) on stdlib `urllib` with a 3 s timeout, `probe_consumer_lag` (kafka-python 3.0.11 `KafkaAdminClient.list_group_offsets({group: None})` vs `KafkaConsumer.end_offsets`), and `model_run_status` (🟢 if the last succeeded run < 2 × interval, ⚪ "no runs yet" when empty/missing). Health page stage table is now 0, 1, 1b, 2, 3, 4, 5, 6, with HDFS/YARN expander (YARN apps table) and lag detail. `docker-compose.yml` `x-python.environment` gains `WEBHDFS_URL`, `YARN_RM_URL`, `SCORER_INTERVAL_MINUTES`; same three in `.env.example`.
- Skipped on purpose: `KAFKA_CONSUMER_GROUP` is already added by S1 (`origin/Phase2SlavaS1`, same line, same place), so I didn't add it to compose or `.env.example` (CONTRACTS §1: no duplicate keys). The dashboard defaults to `polymarket-sink` until S1 merges.
- Branch base: `Phase2KevinK2` starts from `Phase2KevinK1` (stage 4 reuses K1's `fetch_model_runs`/`state.model_runs`), so it carries K1 and A1 until those merge.
- Verified:
  - `docker compose run --rm --no-deps -w /app/dashboard --entrypoint python dashboard -m pytest -q -p no:cacheprovider` → `26 passed` (13 new probe tests in `tests/test_sources.py`: reachable OK / reachable failing / unreachable for HDFS, YARN and lag, plus model-run freshness; AppTest of `views/health.py` with probes unreachable → HDFS and YARN rows `⚪ Not running`)
  - `docker compose config dashboard | grep -E 'WEBHDFS_URL|MYSQL_HOST'` → both present
  - `docker compose up -d` (default stack, no Hadoop); `docker compose restart dashboard && sleep 15 && curl -fs http://localhost:8501/ >/dev/null && echo UP` → `UP`
  - `docker compose logs --since 1m dashboard | grep -ci traceback` → `0`
  - Live AppTest of the health page: 0 files 🟢 3,177 published · 1 Kafka 🟢 · 1b lag 🟢 `lag 0 messages` · 2 Cassandra 🟢 24,057 trades · 3 MySQL 🟢 · 4 Spark 🟢 (from the seeded `dev-` run; no real Spark run exists here yet) · 5 HDFS ⚪ Not running · 6 YARN ⚪ Not running
- Observation: `polymarket-trades` retains 0 messages (retention expired; no new trades since Data API v1 returned 410, see S0).
- Human check: open the Pipeline health page and confirm HDFS and YARN show ⚪ Not running and Consumer lag shows a number.
- Human check: Hadoop is a stretch goal (README update 2026-11-29); if the hadoop profile ever runs, confirm HDFS/YARN go 🟢 and the YARN table lists Spark apps.
- Files: `dashboard/{config,sources}.py`, `dashboard/views/health.py`, `dashboard/tests/{test_sources,test_pages}.py`, `docker-compose.yml`, `.env.example`, `STATUS.md`, this report
- Next: K3 (`e2e_check.py`, demo runbook); open K1/K2 PRs once A1 is on `origin/main`.
- Contract questions / blockers: A1 has no PR yet.

### 2026-12-01 08:58 CT · K4 prep · in progress
- Did: reviewed the S5 debrief (PR #23, the debrief's "Human check" for Kevin) against `STATUS.md` Decisions/Log, `git log origin/main`, the PR list and Roshit's R1 entry. Posted 5 corrections as a review comment on #23: (1) the "Scope" change contradicts Decision 2026-10-22 (local mode + opt-in Hadoop was decided then; YARN came back Nov 19 and was dropped Nov 29); (2) R1 parity matched the *features* to 1.4e-13 but the top-20 flags only 17/20 and 20/20; (3) R1 (#18) is unmerged, so "pandas until Nov 28" should read "MLlib ready on Nov 28"; (4) the v1 410 was caught Nov 22 by the Actions smoke run (#17), and live v2 trades now flow, so the demo uses fresh trades; (5) the Phase 1 stack merged at ~21:40 CT Oct 27, not Oct 28.
- Demo plan change: live data is flowing again, so the K3 runbook and K4 demo script will trace a **fresh live trade** (newest `trades_*.jsonl`, which `e2e_check.py` picks by default), not the backfilled October data. The backfill moves to the fallback ("if Polymarket is down, the backfilled data is already in Cassandra"). The README's "Data on Roshit's VM" `--end 2026-10-22T21:00` workaround is no longer needed for the demo.
- Verified:
  - `gh pr review 23 --comment …` → `kevinonomah COMMENTED 2026-12-01T14:58:21Z`
  - `grep -n "Spark runs in its own container (local mode)" STATUS.md` → Decision row dated 2026-10-22
  - `gh pr list --state all` → #18, #20, #21, #22 still OPEN; #17 merged 2026-11-23
- Caveat, this VM: the puller here still runs the pre-S0 code (this checkout doesn't have `origin/Phase2SlavaS0`), so it logs `trades request failed: HTTP 410` and the newest trades file is from 2026-10-28. Fresh trades reach this VM once S0 (#20) merges. The demo runs on Roshit's VM, which needs S0 merged (or checked out) before the dry run.
- Files: this report
- Next: K3 (`scripts/e2e_check.py`, `docs/demo-runbook.md` built around a fresh trade), then K4.
- Contract questions / blockers: A1 still has no PR (blocks K1/K2 PRs); S0 #20 must merge for fresh trades on the demo VM.
- Human check: confirm in the team chat that Roshit's VM shows new `trades_*.jsonl` files from today before the Dec 1 dry run.
