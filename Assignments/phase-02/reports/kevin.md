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

### 2026-12-01 09:16 CT · K3 · in progress (acceptance passes in local mode; PR waits for A1, R1, S0, S1)
- Did: `scripts/e2e_check.py` traces one real trade through 7 stages (file, kafka, cassandra, mysql markets + rules_text, model run, flags, hdfs) with PASS/FAIL/SKIP and evidence; exit 0 when nothing FAILs. Flags `--market-id`, `--record-id`, plus `--flagged` (a trade inside the top flagged window of the latest succeeded run's period, for the demo). Reuses the dashboard's settings and probes; no new dependencies. `docs/demo-runbook.md`: prerequisites, T-60 table with Dec 1 timings, the 3-minute live path with clicks and lines, fallbacks (Spark failure, exit 75/2, Polymarket down, consumer, YARN stretch, VM dies), shutdown without `-v`. Root `README.md`: architecture block (file stage, 3 topics, Spark local default with YARN opt-in, scheduler) and a Phase 2 "Current status".
- Fresh data: the demo now traces **live trades**. Restarted the puller on S0's code (410 gone), ran `backfill --hours 24` → `892 trades`; Cassandra `max(traded_at)` = `2026-12-01 15:03:26 UTC`; live cycle files keep arriving (`trades_438f1a98…_000022.jsonl`, traded 15:06 UTC).
- Branch base: `Phase2KevinK3` = `Phase2KevinK2` + `origin/Phase2RoshitR1` + `origin/Phase2SlavaS0` + `origin/Phase2SlavaS1`. Conflicts were all "both sides added" in `docker-compose.yml`, `.env.example`, `STATUS.md` and `reports/slava.md`; kept both (S1's `KAFKA_CONSUMER_GROUP`/`STORE_RETRY_MAX_SECONDS` in `x-python`, report entries and Log rows in time order); `docker compose config -q` passes. **Not merged:** `origin/Phase2SlavaS2` conflicts with S0 inside `scripts/pull_polymarket.py` (Slava's code), so I aborted it per README "Branches and PRs". Only 2–3 tracked markets trade until S0+S2 are reconciled.
- Checked for teammate updates (`git fetch --all`): no new pushes from Alvin or Slava since 2026-11-30 21:43 CT; no PR merged since #17. A1 still has no PR.
- Verified:
  - `docker compose up -d` … `docker compose ps -a` → cassandra, kafka, mysql healthy; puller, loader, consumer, dashboard Up; mysql-migrate, kafka-init, cassandra-init Exited (0)
  - `docker compose --profile jobs build spark-scorer` → `Image polymarket-spark:dev Built`
  - `SPARK_MASTER='local[2]' MODEL_DIR=file:///app/data/models FEATURES_DIR=file:///app/data/features docker compose run --rm spark-scorer` → `run 8d528c93-f048-4d9e-962c-6d5c545370a6 succeeded: engine=spark-local k=4 windows=192 flagged=3` (3 m 12 s; elbow k=2 822.9 … k=8 162.0). No `scheduler` service exists yet (S3), so the brief's stop/start scheduler part was skipped.
  - `docker compose run --rm --no-deps --entrypoint python dashboard scripts/e2e_check.py` → 7 lines, `RESULT: PASS (6 pass, 0 fail, 1 skip)`, exit 0 (HDFS SKIP: no hadoop profile); traced trade 15:06 UTC today
  - `… e2e_check.py --flagged` → market 561229 window 04:15–04:30 UTC `FLAGGED, score 9.33`, `RESULT: PASS`, exit 0
  - `… pytest -q -p no:cacheprovider` (dashboard) → `26 passed`
  - Runbook walk-through (headless AppTest on the live data): Pipeline health stages 0–4 🟢, 5/6 ⚪; Flagged windows top row JD Vance 04:15 score 9.33 → drill-down → "Fetch raw trades from Cassandra" → `2 raw trade(s)`, "Spark counted 2 … Cassandra returned 2 ✔ they match"; Model page Status 🟢 succeeded, spark-local, k=4, 3 flagged. Real flags carry `run_id` 8d528c93… in `features`.
  - Removed the `dev-` seed rows (`seed_dev_data.py --remove` → `removed dev- sample rows`) so the dashboard shows only real data.
- Runbook gaps found and fixed while walking it: added the 24 h backfill step (few markets trade until S2), `--flagged` so nobody hunts for a record id on stage, the "Last 24 hours" sidebar setting, and a line for the 2-trade top flag (documented 1–2-trade limitation).
- Human check: walk the runbook's 3-minute path in a browser on Roshit's VM (aarch64) during the dry run, with a timer, and re-time T-60 there (the Spark image build and run will differ from this x86_64 VM).
- Human check: Slava to reconcile S2 with S0 in `scripts/pull_polymarket.py` (they conflict) so the demo tracks markets that still trade.
- Files: `scripts/e2e_check.py`, `docs/demo-runbook.md`, `README.md`, `STATUS.md`, this report
- Next: K4 (presentation outline, demo script, Q&A); open K1/K2/K3 PRs as their preconditions merge.
- Contract questions / blockers: A1 (no PR), R1 #18, S0 #20, S1 #21 unmerged; K3's PR can't be clean against `main` until they merge.

### 2026-12-01 09:21 CT · K1, K2, K3 · PRs opened (not to be merged yet)
- Did: opened #24 (K1), #25 (K2) and #26 (K3) into `main` with the brief's titles. Each body says what must merge first. Agreed merge order: A1 → R1 #18, S0 #20, S1 #21 → K1 #24 → K2 #25 → K3 #26. Nothing merged by me. Added a "PR opened" row per branch in `STATUS.md` and carried the rows up the stack (K1 → K2 → K3 merges).
- Verified: `gh pr create …` → https://github.com/roshitniraula/project-641/pull/24, /25, /26; `git fetch --all` beforehand → `main` still at b45310c (#17), no new teammate pushes.
- Files: `STATUS.md`, this report
- Next: after each upstream merge, `git merge origin/main` into the open K branches so their diffs shrink to dashboard-only; K4.
- Contract questions / blockers: A1 still has no PR; Alvin needs to open it so the chain can start.

### 2026-12-01 09:38 CT · K1, K2, K3 · browser check and timed walk-through (this VM; demo-VM dry run still to do)
- Did: opened the Model and Pipeline health pages in a real browser (Playwright Chromium 1.49, 1440×900, against the live stack) and walked the runbook's 3-minute path with a timer, screenshots and a video. Pages look right: Model shows 🟢 succeeded / spark-local / k=4 (source: elbow) / 3 of 192, the elbow chart marks "chosen k = 4" where the curve bends, cluster shares mark "1.0% · small" with its caption, run history lists run 8d528c93; health shows stages 0–4 🟢 and 5 HDFS / 6 YARN ⚪ Not running; drill-down shows the rules text and "Spark counted 2 … Cassandra returned 2 ✔".
- Fixed what the browser showed:
  - K1 (`views/model.py`): the KPI captions ("27 min ago", app id, "source: elbow", "of 192 scored") had ↑ arrows that read as increases → `delta_arrow="off"`.
  - K2 (`views/health.py`): the stage table showed literal backticks (cells don't render Markdown) → stripped for display.
  - K3 (`docs/demo-runbook.md`): the Spark row is 🟢 only while the last success is under 30 min old, and there's no scheduler yet (S3), so a T-60 scoring run would be 🔴 on stage → score at **T-15**. Added the measured timings and "open every page once before going on stage".
  - Merged K1 → K2 → K3 (clean).
- Dry-run timings (machine time on this VM, no talking): Pipeline health 14.1 s first render · Flagged windows → Open drill-down 22.2 s · Fetch raw trades + rules text 3.5 s · Model page 9.8 s · browser path 49.6 s total · `e2e_check.py --flagged` 7.3 s wall, `RESULT: PASS (6 pass, 0 fail, 1 skip)`. That leaves about 2 min of the 3-minute slot for talking.
- Verified: dashboard `pytest` → `26 passed` (K2/K3), `11 passed` (K1); `curl -fs http://localhost:8501/` → `UP`.
- Backup material (not committed; `data/`-style local files): `~/demo-backup-2026-12-01/` holds `1-pipeline-health.png`, `2-flagged-windows.png`, `3-market-drilldown.png`, `4-model.png`, `health-tall.png`, `model-tall.png`, `e2e_flagged.txt` and `demo-path-walkthrough.webm` (50 s, silent, automated clicks).
- Human check: the dry run on **Roshit's VM** (aarch64, S0 needed for fresh trades) with all presenters and a timer; paste the per-section times here. I can't reach that VM from here.
- Human check: the recording above is an automated walk on this VM, so record the real 3-minute narrated capture on the demo VM at the dry run.
- Files: `dashboard/views/model.py` (K1), `dashboard/views/health.py` (K2), `docs/demo-runbook.md` (K3), this report
- Next: K4 (outline, demo script, Q&A); Roshit builds the PowerPoint.
- Contract questions / blockers: A1 still has no PR.

### 2026-12-01 09:51 CT · K4 · done (PR open; merges after K3)
- Did: `Assignments/phase-02/deliverables/presentation-outline.md`: 10 slides in 10:00, with speaker, timing, clock and rubric row per slide, and a rubric coverage check. Every member speaks: Roshit 1/6/8, Alvin 3/5, Slava 4/9, Kevin 2/7. Slide 2 moved from Roshit to Kevin (dashboard stakeholder view, evens the load); the outline says it can be swapped back. `presentation-demo-script.md`: the 3-minute demo word for word, in 5 steps with exact clicks, a backup line and screenshot per step, `[…]` placeholders for the demo VM's T-15 run, and the backup screenshot list. `presentation-qa.md`: 12 questions with 2-line answers and owners, plus a hand-over rule.
- Facts checked against sources: BRD numbers (R3 branch `Assignments/business-requirements.md`: $40k/$32k, ~$100k net, ~5 mo, 15/25/35% table, KPIs), feature names (`spark-jobs/common.py` `FEATURES`: 6 z-scored features, `MIN_ACTIVE_WINDOWS = 8`), parity (R1 report), model comparison and Hadoop reasons (README update 2026-11-29), consumer retry cap 60 s (S1 `STORE_RETRY_MAX_SECONDS`). Confirmed on the live stack that the drill-down's "What made this window unusual" chart renders with Spark's feature names.
- Phase 1 question-storm notes: **not found.** Searched the repo, the Phase 1 Drive folder (the Links doc, diagram files) and the Phase 1 pitch deck artifact (it only returns "Slides"). The Q&A is built from the brief's examples, the BRD, the debrief and build experience; the file says so.
- Deck (step 5, optional): skipped. Roshit is building the PowerPoint from the outline.
- Verified:
  - `grep -niE "fraud|manipulat|precision|recall|detect" Assignments/phase-02/deliverables/presentation-*.md` → only the framing reminders
  - Outline timings sum to 10:00
- Human check: Roshit, ask the team whether anyone has the Phase 1 question-storm notes; add the real questions to `presentation-qa.md`.
- Human check: dry run on the demo VM with a timer, every presenter. Paste per-slide times here and fill the demo script's `[…]` values from the T-15 run.
- Human check: record the narrated 3-minute capture of the demo script on the demo VM, and take screenshots 1–5.
- Files: `Assignments/phase-02/deliverables/presentation-{outline,demo-script,qa}.md`, `STATUS.md`, this report
- Next: dry run; merge `main` into the K branches as upstream PRs merge.
- Contract questions / blockers: none for K4; A1 still has no PR.
