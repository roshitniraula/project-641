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

### 2026-11-28 23:31 CT · R3 · done
- Did: branch `Phase2RoshitR3` from `origin/17NovPhase2Reqs` + `origin/main` (STATUS.md conflict: kept both sides). Rewrote `Assignments/business-requirements.md` as the final one-page BRD (545 words with 3 compact tables; the Phase 1 version had about 1,150):
  - R5 is now Spark MLlib K-means with k chosen per run by the elbow rule (typical k 4–5).
  - Added the 15-minute schedule (R6), the model-run and health views (R7) and restart survival (R8).
  - The stakeholder table now says where each stakeholder interacts in the running system.
  - The ROI table is compacted, with the KPIs (and where they come from) underneath.
  - Kept the framing; the thin-window limitation and the assumptions are stated.
  - YARN/HDFS is future work (update 2026-11-29).
  Added `Assignments/phase-02/deliverables/business-requirements-final.py`, which builds the .docx from the .md (Letter, 1" margins, 11 pt body, 9 pt tables), and the generated `business-requirements-final.docx`. Added the k decision to the STATUS.md Decisions table.
- Verified: `docker compose run --rm --no-deps --entrypoint sh puller -c "pip install --user -q python-docx && python Assignments/phase-02/deliverables/business-requirements-final.py"` → `wrote Assignments/phase-02/deliverables/business-requirements-final.docx`
- Verified: LibreOffice 7 headless (throwaway container, Carlito font = Calibri metrics) `--convert-to pdf` → `pages 1`
- Files: Assignments/business-requirements.md, Assignments/phase-02/deliverables/business-requirements-final.{py,docx}, STATUS.md, Assignments/phase-02/reports/roshit.md
- Next: S5 (Slava) can start from this branch's .docx; A3 (Alvin) should match the stakeholder table.
- Human check: open the .docx in Word and confirm it is one page (the check used LibreOffice with Calibri-metric fonts).
- Human check: the Phase 1 BRD's live copy was a Claude doc (artifact 8Q22VpBfi2vpT84cqtytpG); update or retire it so it doesn't contradict this final version.
- Contract questions / blockers: none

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

### 2026-12-02 01:32 CT · R3 · done
- Did: applied the teammate review fixes to `Assignments/business-requirements.md`, regenerated the .docx and added a PDF copy:
  - ROI: the net-saving row now names the per-scenario one-time cost behind the payback (`one-time $50k / $40k / $25k → payback`); the figures are unchanged.
  - Done-when checks now match what the system does. R1: "writes a snapshot file (and trades if any); stopped markets are replaced". R6: "a run starts every 15 min and is recorded in `model_runs`" (a quiet run exits 2 and records nothing, so "succeeds" was false). R8 adds "survives a store outage and a reboot".
  - Stakeholders: "Validation page" (was "Review"). Compliance owners set the flag threshold and trade floor in `.env` (`SCORE_THRESHOLD` 2.0, `SCORE_MIN_TRADES` 3).
  - Limits: windows with fewer than 3 trades are scored but not flagged (`--min-trades 3`).
  - Cut to stay on one page:
    - §2 drops ", polled every 30 s," (R1 and the stakeholder table still say it).
    - "saving about $100k a year net" is now "netting about $100k a year".
    - R8 is shorter than the suggested "a store outage doesn't crash the consumer, and the stack comes back after a reboot".
  - Generator changes:
    - Table column widths are now chosen to minimise wrapped lines. Sharing width by longest cell had pushed every "must" cell onto two lines once R8 grew.
    - Headings have 3 pt before them (was 5); tables have a 2 pt gap after them (was 4).
    - Font sizes and margins are unchanged.
- Verified: `docker run --rm --memory 1g --user 1000:1000 -e HOME=/tmp -v "$PWD":/app -w /app --entrypoint sh polymarket-python:dev -c "pip install --user -q python-docx && python Assignments/phase-02/deliverables/business-requirements-final.py"` → `wrote Assignments/phase-02/deliverables/business-requirements-final.docx`
- Verified: `docker run --rm --memory 1g --user 1000:1000 -e HOME=/tmp -v "$PWD/Assignments/phase-02/deliverables":/w -w /w --entrypoint sh brd-libreoffice:tmp -c "soffice -env:UserInstallation=file:///tmp/lo --headless --convert-to pdf --outdir /w business-requirements-final.docx >/dev/null 2>&1; pdfinfo business-requirements-final.pdf | grep Pages"` → `Pages: 1`
  - The last text line ends at 708 pt; the bottom margin is at 720 pt.
  - I checked the rendered page image.
  - Without `-env:UserInstallation`, soffice stops with "User installation could not be completed".
- Verified: `wc -w Assignments/business-requirements.md` → `673` (was 635)
- Files: Assignments/business-requirements.md, Assignments/phase-02/deliverables/business-requirements-final.{py,docx,pdf}, Assignments/phase-02/reports/roshit.md
- Next: push `Phase2RoshitR3` and update its PR. The BRD names `SCORE_THRESHOLD` and `SCORE_MIN_TRADES`, which the scheduler change adds today, so merge after that change.
- Human check: open the .docx in Word and confirm it is one page. The PDF comes from LibreOffice, which has no Consolas, so its code text is set in DejaVu Serif.
### 2026-12-02 01:36 CT · S5 review fixes · done
- Did: with the deadline today, Roshit applied Kevin's review corrections to Slava's debrief (`Assignments/phase-02/deliverables/debrief.md`) and regenerated `debrief.docx`:
  - Scope: keep the Oct 22 plan (Spark local mode, Hadoop optional) instead of putting YARN back into the demo on Nov 19 and dropping it again on Nov 29. The old text contradicted the team's own Decisions.
  - Parity: the MLlib port matched the pandas features to 1.4e-13, and 17–20 of the top 20 flags. Matching the features is not the same as matching the flags.
  - Late Spark: the MLlib scorer was ready only on Nov 28; until then a pandas stand-in did the scoring.
  - External drift:
    - v1 was retired on Nov 5 and caught on Nov 22.
    - The v2 fix restored live trades on Nov 30.
    - The consumer crash-looped whenever a store was down.
  - Merges happened on the eve of the Oct 28 deadline, not on Oct 28.
  - The debrief does not mention 1–2-trade windows, so no `--min-trades` note was added.
  - To stay within 300 words:
    - Shorter wording in the ingestion, Python image, Phase 1 crunch and VM-limits bullets.
    - Dropped "so a retired endpoint shows up in a day, not weeks" (the drift bullet now gives the Nov 5 → Nov 22 gap).
    - Dropped "that close within hours" (repeats "same-day games").
  - Skipped the optional "went well" clause about scheduled Spark scoring and the dashboard pages, because it would push the debrief past 300 words.
- Verified: `docker run --rm --memory 1g --user 1000:1000 -e HOME=/tmp -v "$PWD":/app -w /app --entrypoint sh polymarket-python:dev -c "pip install --user -q python-docx && python Assignments/phase-02/deliverables/debrief.py"` → `wrote Assignments/phase-02/deliverables/debrief.docx`
- Verified: `wc -w Assignments/phase-02/deliverables/debrief.md` → `300` (was 298)
- Verified: LibreOffice headless (`brd-libreoffice:tmp`, Carlito = Calibri metrics) `soffice --convert-to pdf debrief.docx; pdfinfo debrief.pdf` → `Pages: 1`
  - The text ends at 430 pt of the 792 pt page, about half a page (it ended at 444 pt before).
  - The PDF was written to a scratch folder, not the repo.
- Files: Assignments/phase-02/deliverables/debrief.{md,docx}, Assignments/phase-02/reports/roshit.md
- Next: push `Phase2SlavaS5` and update PR #23; Slava and Kevin confirm the wording.
- Human check: the Dec 2 Decisions row on `main` gives 19/20 top-20 overlap after `--min-trades 3`; the parity line keeps Kevin's "17–20 of the top 20", which was measured before that change.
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

### 2026-12-02 01:59 CT · Wrap-up and demo VM verification · done
- Did: README status (S3 done, 11 services, future work); runbook re-timed on the demo VM (aarch64) with measured RAM, scheduler-based scoring, `--no-deps`, reboot note and the trade-floor talking point; presentation outline/script/Q&A updated (scheduler, `SCORE_THRESHOLD`/`SCORE_MIN_TRADES`); dashboard caption no longer says "manipulation"; STATUS log rows for every merge; final deck `presentation-final.pptx` + `.pdf` (16 slides, live screenshots from the demo VM, updated diagram).
- Verified: stack on `main` → 11 services Up; puller `10/10 snapshots valid`; scheduler `status=succeeded` every 15 min (k=4, 864 windows, 16 flagged, 37–71 s)
- Verified: `e2e_check.py --flagged` → `RESULT: PASS (6 pass, 0 fail, 1 skip)`; health page stages 0–4 🟢, HDFS/YARN ⚪
- Verified: memory during a scheduled run + headless browser → min available 1,696 MB, max swap 767 MB, scheduler peak 971 MiB, no OOMKilled
- Verified: dashboard tests 26 passed; `docker compose config` valid
- Human check: reboot test (`sudo reboot`, then `docker compose ps`); dry run with all four at 4 pm CT; D2L upload by 6 pm CT; Alvin's `.vsdx` export
- Contract questions / blockers: none
