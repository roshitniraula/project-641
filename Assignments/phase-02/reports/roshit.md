# Roshit: Phase 2 report log

Append one entry per agent turn, newest at the bottom, then commit it together with that turn's work. The format and rules are in [`../README.md`](../README.md#reporting-after-every-turn-write-a-report-entry-and-commit). The brief is [`../roshit.md`](../roshit.md).

<!-- Example:
### 2026-11-20 14:05 CT · R1 · in progress
- Did: …
- Verified: `command` → key output line
- Files: …
- Next: …
- Contract questions / blockers: none
-->

### 2026-11-28 22:57 CT · R1 · in progress
- Did: branch `Phase2RoshitR1` from `origin/17NovPhase2Reqs` + `origin/main` (STATUS.md conflict: kept both sides' log rows). Moved shared code to `spark-jobs/common.py` (Python 3.8, `run_id` option on `write_mysql`); added `--end`/`--dump-json` to the pandas scorer. Added `docker/spark/Dockerfile`, `spark-jobs/submit.sh`, the `x-spark` anchor + `spark-scorer` service, `.env.example` Spark variables, `spark-jobs/score_windows_spark.py` (DataFrame ops + `pyspark.ml` KMeans, no UDFs) and `spark-jobs/parity_check.py`.
- Verified: pandas scorer before/after the refactor, `--end 2026-10-22T21:00 --hours 24` and `--end 2026-10-29T00:00 --hours 17` → byte-identical `--dump-json` and stdout (768 windows/27 flagged; 408/23)
- Verified: `docker compose run --rm --entrypoint python3 spark-scorer -c "import sys,numpy,pandas;print(sys.version_info[:2])"` → `(3, 8)`; `docker compose run --rm spark-scorer --version` → `version 3.5.0`
- Verified: `spark-scorer --dry-run --k 4 --end 2026-10-22T21:00 --hours 24 --dump-json …` → exit 0, 768 windows, 27 flagged; `parity_check.py` vs pandas → `max abs feature difference: 2.29e-14`, `top-20 flagged overlap: 17/20`, `PARITY OK`. Same for `--end 2026-10-29T00:00 --hours 17` → 408 windows, 23 flagged, 1.39e-13, 20/20, `PARITY OK`
- Files: spark-jobs/common.py, spark-jobs/score_windows_local.py, spark-jobs/score_windows_spark.py, spark-jobs/submit.sh, spark-jobs/parity_check.py, docker/spark/Dockerfile, docker-compose.yml, .env.example, STATUS.md
- Next: elbow run, write path (model_runs via the CONTRACTS §5 DDL applied by hand until A1), lock test, README; ML model choice under review (K-means vs alternatives)
- Contract questions / blockers: (1) Cassandra trades on this VM end 2026-10-28 23:26 UTC, not 2026-11-05, so the brief's `--end 2026-11-04T00:00 --hours 72` window has no trades; using 2026-10-21/22 and 2026-10-28 instead. (2) The image's own fake-passwd line has a ':' inside the comment field, which shifts Java's user.home to "-anonymous uid}" and breaks spark-submit; `submit.sh` writes a plain comment and `$HOME` instead (CONTRACTS §6 says to copy it verbatim). (3) This VM is aarch64; the bde2020 Hadoop images are amd64-only (YARN would run emulated). Decision 2026-11-28: Spark local mode is the ML layer, YARN is a stretch goal.

### 2026-11-28 23:24 CT · R1 · done
- Did: finished R1: `spark-jobs/README.md` (status, how to run, exit codes, elbow rule, Python 3.8/no-UDF rules, parity table, thin-window limitation, login fix). Merged `origin/17NovPhase2Reqs` (update 2026-11-29). `model_runs` comes from the CONTRACTS §5 DDL, applied by hand until A1 merges; `mysql-migrate` is left out of `spark-scorer`'s `depends_on` until then.
- Verified: `docker compose build spark-scorer` → `naming to docker.io/library/polymarket-spark:dev`
- Verified: `docker compose run --rm --entrypoint python3 spark-scorer -c "import sys,numpy,pandas;print(sys.version_info[:2])"` → `(3, 8)`
- Verified: `docker compose run --rm spark-scorer --version` → `version 3.5.0`
- Verified: `docker compose run --rm spark-scorer --end 2026-10-22T21:00 --hours 24 --dry-run` → exit 0; `elbow costs: k=2 2956.9, k=3 2312.4, k=4 1831.5, k=5 1384.6, k=6 1265.8, k=7 1118.4, k=8 1058.1`; `k=5 (elbow)`; `flagged 28 windows`
- Verified: `docker compose run --rm spark-scorer --end 2026-10-22T21:00 --hours 24` → `run 0a55a068-3a7f-43c9-84bd-9ed727570622 succeeded: engine=spark-local k=5 windows=768 flagged=28`
- Verified: `model_runs` latest row → `succeeded  spark-local  local-1795928262309  k=5  elbow  768  28`; `flagged_windows` rows with `run_id` → 28 (= windows_flagged)
- Verified: `ls data/models/ data/features/` → `0a55a068-3a7f-43c9-84bd-9ed727570622` in each
- Verified: parity, `--k 4`: `--end 2026-10-22T21:00 --hours 24` → 768 = 768, max diff 2.29e-14, top-20 overlap 17/20, `PARITY OK`; `--end 2026-10-29T00:00 --hours 17` → 408 = 408, 1.39e-13, 20/20, `PARITY OK`
- Verified: lock held on the host → `skipped: another scoring run is in progress`, `exit=75`; an empty period → `no valid trades …`, `exit=2`, no `model_runs` row left
- Verified: `docker compose up -d && docker compose ps` → the 7 default services up, stores healthy, no new long-running service; dashboard tests `6 passed`
- Note: a second run for `--end 2026-10-29T00:00 --hours 17` (`c7813278…`, k=4, 23 flagged) shares a market with the first, so it replaced that market's flags. Run 0a55a068 now has 26 rows, as CONTRACTS §5 specifies ("each run replaces the flagged windows of the markets it scored").
- Files: spark-jobs/README.md, Assignments/phase-02/reports/roshit.md, STATUS.md
- Next: R3 (final BRD). R2 is a stretch goal (update 2026-11-29); it starts only if a ≥10 GB Intel/AMD VM is offered.
- Human check: open the dashboard's Flagged windows page and confirm the Spark run's flags appear (Oct 21–22 and Oct 28 windows).
- Human check: after A1 merges, merge `origin/main` into this branch and add `mysql-migrate` (completed) to `spark-scorer`'s `depends_on`.
- Contract questions / blockers: none open (the test window, passwd fix and ARM/YARN points are settled in the README update 2026-11-29).

### 2026-12-02 01:20 CT · R1 · done (review fixes)
- Did: merged A1 (`Phase2AlvinA1`, now #28 on `main`) into this branch (STATUS.md and `docker-compose.yml`: kept both); `spark-scorer` now depends on `mysql-migrate` (completed). Fixed Slava's #18 review: (1) `common.write_mysql` deletes flags only inside the scored period `[start, end)` (both scorers pass it); (2) a window is flagged only with `trade_count >= --min-trades` (default 3, both scorers; scoring unchanged); (3) `load_trades` filters on `traded_at` before deriving `ts`, so the connector can push the range down; (4) before inserting its row, a run marks any `running` row `failed` (`abandoned: …`; safe because `submit.sh` holds the lock). CONTRACTS §5/§6 and `spark-jobs/README.md` updated.
- Verified: `docker compose up -d` → `polymarket-mysql-migrate | applied /sql/03_model_runs.sql`, Exited (0)
- Verified: Python 3.8 `py_compile` of `common.py` and `score_windows_spark.py` in `polymarket-spark:dev` → `py38 compile OK`
- Verified: `docker compose run --rm spark-scorer --end 2026-10-22T21:00 --hours 24` → `elbow costs: k=2 2956.9 … k=8 1058.1`, `k=5 (elbow)`, `flagged 22 windows with score >= 2.0 and >= 3 trades`, `run cb80c276-… succeeded: engine=spark-local k=5 windows=768 flagged=22`, real 0m45s
- Verified: a fake `running` row inserted before that run → `failed | abandoned: the process ended before the run finished`
- Verified: `docker compose run --rm spark-scorer --end 2026-10-29T00:00 --hours 17` → `k=4 windows=408 flagged=22`; flagged_windows by day before/after: Oct 21 3 · Oct 22 19 · Oct 28 23→22 (the Oct 28 flags of a market scored in both periods survived the Oct 21–22 run; the old code deleted them); `MIN(trade_count)` = 3 for every rewritten day
- Verified: parity `--k 4` → Oct 21–22: 768/768 windows, max diff 2.29e-14, top-20 19/20, flagged 21/21, `PARITY OK`; Oct 28: 408/408, 1.39e-13, 19/20, 22/22, `PARITY OK`
- Verified: concurrent run → `skipped: another scoring run is in progress`, exit=75; `--end 2026-09-01T00:00` → `no valid trades …`, exit=2, 0 `model_runs` rows; 0 rows left `running`
- Files: docker-compose.yml, spark-jobs/common.py, spark-jobs/score_windows_spark.py, spark-jobs/score_windows_local.py, spark-jobs/README.md, Assignments/phase-02/CONTRACTS.md, STATUS.md, Assignments/phase-02/reports/roshit.md
- Next: merge `origin/main`, push, merge #18; then S3 (scheduler, taken over from Slava to balance load)
- Contract questions / blockers: none (CONTRACTS §5/§6 updated here by Roshit, the contract owner)

### 2026-12-02 01:39 CT · S3 · done (taken over from Slava)
- Did: `scripts/schedule_scorer.sh` (delay, then `submit.sh --hours $SCORER_HOURS --threshold $SCORE_THRESHOLD --min-trades $SCORE_MIN_TRADES` every `SCORER_INTERVAL_MINUTES`; exit-code mapping 0/2/75/other; SIGTERM-safe background child + `wait`; prunes run directories beyond `MODEL_KEEP_RUNS`); `scheduler` service (`<<: *spark`, default stack, `restart: unless-stopped`, depends on `cassandra-init`, `mysql-migrate`, `mysql`); scheduler variables in `x-spark.environment` and `.env.example`; `restart: unless-stopped` on kafka, cassandra and mysql; "Scheduled runs" in `spark-jobs/README.md`; CONTRACTS §2 rows.
- Verified: `docker compose config --services` → 11 default services (+ `spark-scorer`, `scorer` in `jobs`); `docker compose config scheduler` lists `MYSQL_HOST`, `CASSANDRA_HOST`, `KAFKA_BOOTSTRAP_SERVERS`, the `SCORE_*`/`SCORER_*` variables, `mem_limit` 1.465 GiB, `restart: unless-stopped`
- Verified: `SCORER_INTERVAL_MINUTES=3 SCHEDULER_INITIAL_DELAY_SECONDS=10 docker compose up -d --no-deps scheduler` → `run … succeeded: engine=spark-local k=4 windows=864 flagged=16` then `scheduler: run finished status=succeeded exit=0 duration=121s next_in=59s`, and 3 min later `duration=59s`; `model_runs`: rows at 07:31:38 and 07:34:37, both `succeeded`
- Verified: during a scheduled run, `docker compose run --rm --no-deps spark-scorer --dry-run` → `skipped: another scoring run is in progress`, exit=75; `docker stats` peak 865.7 MiB / 1.465 GiB
- Verified: `MODEL_KEEP_RUNS=1` → `scheduler: pruned /app/data/models/6b715c70…/` (and features), 1 directory left in each; `time docker compose stop scheduler` → real 0m0.335s (mid-run and idle)
- Note: a `docker compose run` of `spark-scorer` *without* `--no-deps` from another checkout recreates the stores (its `depends_on`), which cut one test run off Cassandra (exit 1, logged `failed`; the loop continued, as it should). Always pass `--no-deps` when the stack is already up.
- Files: scripts/schedule_scorer.sh, docker-compose.yml, .env.example, spark-jobs/README.md, Assignments/phase-02/CONTRACTS.md, STATUS.md, Assignments/phase-02/reports/roshit.md
- Next: merge; recreate the stack from `main` so the stores get the restart policy and the scheduler runs every 15 min
- Contract questions / blockers: none
