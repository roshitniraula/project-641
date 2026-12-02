# Alvin: Phase 2 report log

Append one entry per agent turn, newest at the bottom, then commit it together with that turn's work. The format and rules are in [`../README.md`](../README.md#reporting-after-every-turn-write-a-report-entry-and-commit). The brief is [`../alvin.md`](../alvin.md).

<!-- Example:
### 2026-11-20 14:05 CT · A1 · in progress
- Did: …
- Verified: `command` → key output line
- Files: …
- Next: …
- Contract questions / blockers: none
-->

### 2026-11-30 21:43 CT · A1 · in progress
- Did: branch `Phase2AlvinA1` (created from `main`), then merged `origin/17NovPhase2Reqs` per the README recipe (STATUS.md Log conflict, both sides kept in time order). Added `sql/03_model_runs.sql` (CONTRACTS §5 DDL, verbatim), the one-shot `mysql-migrate` service at the end of `services:` in `docker-compose.yml`, and `sql/README.md` updates (Files row, Migrations, `model_runs` entry). Checked the schema against PR #18 (`Phase2RoshitR1`): every column `insert_run` / `finish_run` / `delete_run` writes exists in the DDL; the job never SELECTs from `model_runs`. No service on `main` reads `model_runs` yet, so no `depends_on` was changed here; `spark-scorer` gets `mysql-migrate: service_completed_successfully` in #18 after A1 merges (as Roshit's R1 entry says).
- Verified (existing volume `polymarket_mysql_data`, created 2026-10-14; no `down -v`):
  - baseline on `main`: `SHOW TABLES` → `flagged_windows`, `markets`; `SELECT COUNT(*) FROM flagged_windows` → `0` (markets also `0`, so "data survives" was only checked on empty tables)
  - `docker compose up -d` → `docker compose ps -a mysql-migrate` → `Exited (0)`; logs → `applied /sql/03_model_runs.sql`
  - `SHOW TABLES` → `flagged_windows`, `markets`, `model_runs`; `SELECT COUNT(*) FROM flagged_windows` → `0` (same as before)
  - `DESCRIBE model_runs` → 21 columns, types and NULLs as CONTRACTS §5; `SHOW INDEX` → `PRIMARY (run_id)`, `idx_model_runs_started (started_at)`
  - `docker compose up mysql-migrate` (second run) → `applied /sql/03_model_runs.sql`, `exited with code 0`; a third run via `docker compose up -d` → container exit 0
  - INSERT with `status='bogus'` → `ERROR 3819 (HY000): Check constraint 'chk_model_runs_status' is violated.`, exit 1, `model_runs` count stays 0
  - brand-new volume (separate Compose project `a1fresh`, its own throwaway volume, removed afterwards): the init scripts ran `03_model_runs.sql`, then `mysql-migrate` → `applied /sql/03_model_runs.sql`, exit 0, `model_runs` has 21 columns
- Verified with #18 (throwaway local branch `tmp/a1-r1-integration` = this branch + `origin/Phase2RoshitR1`, plus `mysql-migrate` in `spark-scorer`'s `depends_on`; never pushed, deleted afterwards):
  - merge conflicted in `docker-compose.yml` (both add a block at the end of `services:`) and `STATUS.md`; kept both sides; `docker compose config` valid
  - this VM has no trades in Cassandra (Data API v1 retired, S0 not merged), so I seeded synthetic data: 2 markets `a1test-1`/`a1test-2` in MySQL, 1,094 trades on 2026-11-29 in Cassandra
  - `docker compose --profile jobs run --rm spark-scorer --end 2026-11-30T00:00 --hours 24`: Compose ran `mysql-migrate` first (`Exited`), then
    - run 1 → exit 1, Cassandra read `DriverTimeoutException: Query timed out after PT2M`; `model_runs` row `failed` with `error`, `spark_app_id`, `finished_at`
    - run 2 → exit 1, `Unknown column 'trade_count'` writing `flagged_windows` (see blocker below); `model_runs` row `failed`
    - after adding the 3 missing `flagged_windows` columns locally, run 3 → `run 309d2cb8-… succeeded: engine=spark-local k=5 windows=192 flagged=4`; its `model_runs` row has all 21 columns filled (`k_source=elbow`, 7-point `elbow` JSON, 5 `cluster_shares`, `markets_scored=2`, `windows_flagged=4`, `model_path`/`features_path` under `file:///app/data/`, `error` NULL); 4 `flagged_windows` rows carry that `run_id`
  - cleanup: deleted the 3 `model_runs` rows, the `a1test-*` markets, flagged windows and Cassandra partitions, and `data/models`, `data/features`, `data/locks` (none existed before); counts back to 0
- Files: `sql/03_model_runs.sql`, `sql/README.md`, `docker-compose.yml`, `STATUS.md`, this report
- Next: open the PR (`gh` is not installed on this VM); post in the team chat
- Contract questions / blockers:
  - This VM's MySQL volume predates `06a74bb` (2026-10-22): `markets` has no `rules_text` and `flagged_windows` had no `trade_count`/`volume`/`z_score_volume`. The consumer has crash-looped on `Unknown column 'rules_text'` since the stack started (52 restarts, before A1 was up), which is why `markets` is empty here. `mysql-migrate` only applies `03+`, and CONTRACTS §5 says `flagged_windows` has no schema change and migrations use no bare `ALTER`. Question for Roshit: should a guarded, idempotent `04_*.sql` add these columns to old volumes, or should affected teammates fix their volume by hand? Locally I added only the 3 `flagged_windows` columns (table had 0 rows); `markets.rules_text` is still missing on this VM.
  - Not A1: the second `docker compose up -d` took about 6 minutes: `mysql-migrate` exited at once and `kafka-init` exited about 6 minutes later (it logged `Created topic` for all 3 topics, so the topics weren't there).
- Human check: tell Roshit, Kevin and Slava in the team chat that A1 is up for review (R1, K1 and K2 wait on it)

<!-- Alvin: add your other A1 work here (e.g. the PR link once opened, team-chat notes, anything done outside this agent run). -->
