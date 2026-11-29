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
