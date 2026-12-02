# Project Status

The running record of decisions and changes in this repo. Every branch adds to it; see "Workflow rules" in [`README.md`](README.md).

- **Decisions:** what was decided, when, by whom, and why. Add a row whenever a design question is settled. Never rewrite an old row; add a new one that supersedes it.
- **Log:** one row when you check out a new branch, one when you open its PR, and one when it merges. Newest at the bottom.
- **Next up:** the current work queue. Tick items off as their PRs merge.

Deadlines: **Phase 1, Wed Oct 28, 2026** (moved from Oct 14). **Phase 2, Wed Dec 2, 2026.** Rubric and deliverables: [`Assignments/phase-01.md`](Assignments/phase-01.md).

## Decisions

| Date | Decision | By | Why / details |
|---|---|---|---|
| 2026-10-09 | Spark runs on Hadoop: YARN schedules the batch job, HDFS holds staging data and model output | Roshit | Course wants Hadoop; see `Assignments/phase-01.md` Decisions. Superseded in part by 2026-10-22 (Hadoop becomes opt-in) |
| 2026-10-09 | The data puller lives in `scripts/` and collects both order-book snapshots and trades | Roshit | Trades keep the K-means features possible; see `docs/polymarket-data-puller-spec.md` |
| 2026-10-09 | The pandas/numpy scorer `spark-jobs/score_windows_local.py` stands in for Spark until Spark exists | Roshit | Fed the first end-to-end dashboard demo |
| 2026-10-22 | Merge PR #5 (SQL schema) and `kafka/initial-setup` as they are, then fix integration issues in follow-up PRs | Roshit (approved 2026-10-22, 3:45 pm) | Keeps everyone's work and authorship in history; fixes are scoped one PR per area |
| 2026-10-22 | Ingestion: the puller stays unchanged and writes JSONL files; `ingestion/producer.py` becomes a file loader that publishes them to Kafka; `streaming/consumer.py` writes Cassandra and MySQL | Roshit (approved 2026-10-22, 3:45 pm) | Reuses the verified puller, allows replay of old files, and nothing is lost while Kafka is down |
| 2026-10-22 | Phase 1 target (Oct 28): live Polymarket data end to end, with the pandas scorer as the ML stage. Spark MLlib follows for Phase 2 | Roshit (approved 2026-10-22, 3:45 pm) | Phase 1 needs a working proof of concept, not the full build |
| 2026-10-22 | Spark runs in its own container (local mode). Hadoop (HDFS + YARN) becomes an opt-in Compose profile for teammates whose VMs have more RAM | Roshit (approved 2026-10-22, 3:45 pm) | A 7 GB VM can't hold Kafka, Cassandra, MySQL and Hadoop together |
| 2026-10-22 | Workflow: one branch per ticket item, log rows in this file, Roshit reviews every PR before it merges | Roshit (approved 2026-10-22, 3:45 pm) | One review gate and a readable history |
| 2026-10-22 | Kafka topics: `polymarket-trades`, `polymarket-snapshots`, `polymarket-markets`, 3 partitions each, keyed by `market_id` | Roshit (approved 2026-10-22, 3:45 pm) | Resolves Q6: snapshots get their own topic and the Cassandra `snapshots_by_market` table |
| 2026-10-22 | Market metadata and rules text reach MySQL through Kafka: the loader publishes `data/metadata/markets.json` to `polymarket-markets`, and the consumer upserts `markets` | Roshit (approved 2026-10-22, 3:45 pm) | Resolves Q5 (who loads metadata). Keeps the one-directional flow API → Kafka → stores |
| 2026-10-22 | One Python image (`docker/python/Dockerfile`, Python 3.11) runs the puller, loader, consumer, dashboard and scorer as separate Compose services | Roshit (approved 2026-10-22, 3:45 pm) | Phase 1 "Python container" deliverable; resolves Q4 (one image, one service per component) |
| 2026-10-22 | Hadoop profile (Phase 2) will start from the `bde2020/hadoop-*:2.0.0-hadoop3.2.1-java8` images the class lab uses | Proposed, awaiting Roshit | Answers Q3 by matching the class lab; the images are already on Roshit's VM |
| 2026-11-19 | ML layer: a PySpark MLlib K-means job (`spark-jobs/score_windows_spark.py`) runs on YARN on the demo VM and in Spark local mode on every other VM; the pandas scorer stays as the reference | Roshit (approved 2026-11-19) | The brief requires Spark MLlib, and every VM keeps an ML layer. Supersedes 2026-10-22 "Spark runs in its own container (local mode)" in part |
| 2026-11-19 | Hadoop stays an opt-in `hadoop` Compose profile, built from the `bde2020/hadoop-*:2.0.0-hadoop3.2.1-java8` images and sized for a 10 GB VM | Roshit (approved 2026-11-19) | Settles the 2026-10-22 "Proposed" row; the default stack must still fit a 7 GB VM |
| 2026-11-19 | k for K-means is chosen on every run by the elbow rule over k = 2..8 and recorded in `model_runs`; `--k` overrides | Roshit (approved 2026-11-19) | Settles "final k" (architecture draft §8) as a rule rather than a constant; R3 records the typical k |
| 2026-11-19 | New MySQL table `model_runs` plus a `mysql-migrate` job, so existing volumes get new tables; all Phase 2 names, ports, paths and limits are fixed in `Assignments/phase-02/CONTRACTS.md` | Roshit (approved 2026-11-19) | Lets the Phase 2 tasks run in parallel against one contract |
| 2026-11-19 | The puller polls only active markets and replaces stopped ones up to `PULLER_MARKETS` | Roshit (approved 2026-11-19) | 7 of the 10 October markets stopped trading; changes the spec's "stopped markets stay in the files" behaviour (S2) |
| 2026-11-19 | The Phase 2 demo runs on a teammate's VM with at least 10 GB RAM (which VM: to be named) | Roshit (approved 2026-11-19) | Spark on YARN plus the full stack doesn't fit a 7 GB VM with no swap |
| 2026-11-19 | Phase 2 split: Roshit ML layer + final BRD; Alvin `model_runs`, Hadoop profile + final diagram; Slava consumer retry, market rotation, scheduler, HDFS archive + debrief; Kevin dashboard Model/health pages, end-to-end check, runbook + presentation lead | Roshit (approved 2026-11-19) | Keeps each owner's area and spreads paperwork so everyone can present their part. Briefs in `Assignments/phase-02/` |
| 2026-11-19 | Agents working Phase 2 tasks append a report entry to `Assignments/phase-02/reports/<name>.md` and commit after every turn | Roshit (approved 2026-11-19) | A visible, per-turn record of progress and verification |
| 2026-11-19 | Phase 2 branching: `17NovPhase2Reqs` is a docs-only branch that is never merged on its own. Each task gets its own branch `Phase2<Name><Task>` (e.g. `Phase2AlvinA1`), created from `origin/17NovPhase2Reqs` with `origin/main` merged in, and its own PR into `main`. Merge, not rebase | Roshit (approved 2026-11-19) | The docs change no code; one PR per task lets cross-person dependencies (A1 → R1, K1, K2; A2 → R2, S4, K3; R1 → S3, K3) land as soon as they pass. Supersedes the `<area>/…` names in the Phase 2 briefs |
| 2026-11-19 | Reviews: Roshit reviews and merges teammates' PRs; any one teammate approves Roshit's own PRs before he merges them | Roshit (approved 2026-11-19) | No one approves their own work |
| 2026-11-29 | Spark local mode is the ML layer; Hadoop/YARN (A2, R2, S4 and the Hadoop parts of K2/K3/A3) is a stretch goal, done only if a teammate offers an Intel/AMD VM with ≥10 GB by Nov 30 noon CT. The demo runs on Roshit's VM | Roshit (approved 2026-11-28) | Roshit's VM is aarch64 and the bde2020 Hadoop images are amd64-only (emulated), and no ≥10 GB VM was named. Supersedes 2026-11-19 "demo runs on a teammate's VM with at least 10 GB" |
| 2026-11-29 | The model stays MLlib K-means with the elbow rule; thin windows (1–2 trades) scoring high is documented as a limitation, with no scoring change | Roshit (approved 2026-11-28) | Compared on the October data with a Gaussian mixture, Isolation Forest and PCA: K-means was the most stable across seeds and k, and is MLlib-native; GMM was unstable |
| 2026-11-28 | Final k: chosen on every run by the elbow rule over k = 2..8; typical k on our data is 4–5 (k=5 for Oct 21–22, 8 markets; k=4 for Oct 28, 6 markets, from `model_runs`) | Roshit (approved 2026-11-19, value recorded 2026-11-28) | Settles architecture draft §8 "final k" (R3) |
| 2026-12-02 | Flag only windows with at least 3 trades (`--min-trades 3`); scores are unchanged. Each run replaces flags only inside its scored period, and the next run marks a killed run's `running` row `failed` | Roshit | Slava's #18 review: thin windows topped the live queue (2–3 trades, $42), the old `DELETE` would have erased every older flag on each scheduled 24 h run, and killed runs stayed `running` forever. Parity still OK (19/20 top-20 overlap on both periods) |
| 2026-12-02 | S3 (scheduler) moves from Slava to Roshit; it adds `SCORE_THRESHOLD`, `SCORE_MIN_TRADES` and `MODEL_KEEP_RUNS` (48) and keeps only that many model/feature run directories. Kafka, Cassandra and MySQL get `restart: unless-stopped` | Roshit | Slava had 6 tasks (README Known risks: uneven load) and the demo needs scheduled runs today. The demo VM rebooted on Dec 2 and the stores (no restart policy) stayed down while the apps came back (R8) |
| 2026-12-02 | Teammates' PRs that conflict with `main` merge through `merge/prNN-*` branches (the PR's commits unchanged + a keep-both merge of `main`), so teammates' branches aren't rewritten and GitHub marks their PR merged. Roshit's own S3 and wrap-up PRs merge once their tests pass, without waiting for a teammate review | Roshit | Deadline day; every PR conflicted with the others in STATUS.md; teammates offline overnight |

## Log

| Date | Branch | Who | Event | Summary |
|---|---|---|---|---|
| 2026-10-22 | `sql/initial-schema` (PR #5) | Roshit | approved | Approved for merge 3:45 pm; integration fixes follow in `sql/integration-fixes` |
| 2026-10-22 | `kafka/initial-setup` | Roshit | approved | Approved to open a PR and merge, 3:45 pm; fixes follow in `infra/compose-services`, `ingestion/file-loader`, `streaming/cassandra-mysql-sink` |
| 2026-10-22 | `docs/status-and-workflow` | Roshit | checkout | Add STATUS.md and workflow rules to README/AGENTS |
| 2026-10-22 | `sql/integration-fixes` | Roshit | checkout | Restore `markets.rules_text` and `flagged_windows.trade_count/volume/z_score_volume` so the dashboard and scorer work with the PR #5 schema; seed and CQL comment fixes |
| 2026-10-22 | `infra/compose-services` | Roshit | checkout | Python image and services (puller, loader, consumer, dashboard, scorer), Kafka topic and Cassandra schema init jobs, Kafka data persistence, 512 MB heaps |
| 2026-10-22 | `ingestion/file-loader` | Roshit | checkout | `producer.py` becomes the file loader: puller files and the market registry → Kafka, files moved to `processed/` for replay. Verified with live data: 8,278 trades, 10 snapshots, 10 markets |
| 2026-10-22 | `streaming/cassandra-mysql-sink` | Roshit | checkout | `consumer.py` writes trades and snapshots to Cassandra and markets (with rules text and live odds) to MySQL; at-least-once, idempotent. Verified: 8,278 trades, 10 snapshots, 10 markets; replay left counts unchanged |
| 2026-10-22 | `spark/cassandra-source` | Roshit | checkout | Scorer reads trades from Cassandra and markets from MySQL (default), writes `features` JSON; `--source files` kept for no-Docker runs. Both sources identical on live data: 768 windows, 28 flagged |
| 2026-10-28 | `streaming/cassandra-mysql-sink` | Slava | fix | Consumer skips records it can't write (bad JSON, missing `traded_at`, bad time) instead of crash-looping on re-delivery. Verified: 5 malformed messages across the 3 topics skipped, a valid trade after them stored, 0 restarts |
| 2026-10-28 | `sql/integration-fixes` (#9) | Slava | merged | Merged into `main` in stack order; full pipeline verified live (18.5k backfilled trades → 15 flagged windows on the dashboard) |
| 2026-10-28 | `infra/compose-services` (#10) | Slava | merged | Merged into `main` in stack order; full pipeline verified live (18.5k backfilled trades → 15 flagged windows on the dashboard) |
| 2026-10-28 | `ingestion/file-loader` (#11) | Slava | merged | Merged into `main` in stack order; full pipeline verified live (18.5k backfilled trades → 15 flagged windows on the dashboard) |
| 2026-10-28 | `streaming/cassandra-mysql-sink` (#12) | Slava | merged | Merged into `main` in stack order; full pipeline verified live (18.5k backfilled trades → 15 flagged windows on the dashboard) |
| 2026-10-28 | `spark/cassandra-source` (#13) | Slava | merged | Merged into `main` in stack order; full pipeline verified live (18.5k backfilled trades → 15 flagged windows on the dashboard) |
| 2026-10-28 | `Dashboard` (#6) | Slava | merged | Merged into `main` in stack order; full pipeline verified live (18.5k backfilled trades → 15 flagged windows on the dashboard) |
| 2026-10-28 | `kafka/initial-setup` (#8) | Slava | closed | Superseded by #10–#12 |
| 2026-10-28 | `docs/repo-cleanup` | Slava | checkout | Post-merge cleanup: tick Next up, tracker Q4–Q6 resolved, READMEs match the merged pipeline, drop the duplicate `dashboard/compose.dashboard.yml` and Dockerfile |
| 2026-10-28 | `dashboard/demo-polish` | Roshit | checkout | Supersedes `dashboard/pipeline-view`: puller-files stage and per-stage counts on the Pipeline health page, "not evidence of manipulation" copy on the overview, `mem_limit` caps for a 7 GB VM with no swap, v2 architecture diagram. Verified live: 2,014 files, 17,203 Kafka messages, 8,925 Cassandra trades; 6 dashboard tests pass |
| 2026-10-28 | `dashboard/demo-polish` (#15) | Roshit | merged | Merged into `main` (row added 2026-11-19; it was missing) |
| 2026-11-19 | `17NovPhase2Reqs` | Roshit | checkout | Phase 2 work order: mission, contracts, one brief and report log per teammate in `Assignments/phase-02/`. Branch name kept as requested, an exception to the `<area>/…` rule |
| 2026-11-19 | `17NovPhase2Reqs` | Roshit | update | Per-task branches `Phase2<Name><Task>` from this docs branch, PR per task into `main`, teammate approval for Roshit's PRs; known risks flagged to their owners in the Phase 2 README |
| 2026-11-22 | `infra/puller-actions` | Kevin | checkout | GitHub Actions workflow `.github/workflows/puller.yml` runs the puller (discover → backfill → collect) on a hosted runner and uploads the JSONL files as the `puller-output` artifact |
| 2026-11-22 | `infra/puller-actions` (#17) | Kevin | PR opened | Smoke run 45101341014 passed (10 markets, 3 snapshot files). Found: Data API v1 `/trades` now returns 410 (retired); puller trade collection needs a v2 migration, separate ticket |
| 2026-11-28 | `Phase2RoshitR3` | Roshit | checkout | R3: final one-page BRD (.md + generated .docx) |
| 2026-11-28 | `Phase2RoshitR3` | Roshit | PR opened | One page confirmed in LibreOffice; human check in Word pending |
| 2026-11-28 | `Phase2RoshitR1` | Roshit | checkout | R1: PySpark MLlib scorer, Spark image, launcher, parity check. Spark local mode on this aarch64 VM |
| 2026-11-28 | `Phase2RoshitR1` | Roshit | PR opened | R1 acceptance passed in local mode: elbow k=5, 768 windows, 28 flagged (Oct 21–22); parity OK on two periods; lock exit 75; empty period exit 2 |
| 2026-11-30 | `Phase2SlavaS5` | Slava | checkout | S5: ½-page debrief (`deliverables/debrief.md`, 298 words; `.docx` built by `debrief.py`, 1 page, about half filled). Every claim is sourced from STATUS, the reports, git log and phase-01.md; needs teammates' read-through before Dec 2 |
| 2026-11-30 | `Phase2SlavaS5` (#23) | Slava | PR opened | Debrief 298 words, .docx about half a page; teammates to confirm before Dec 2 |
| 2026-11-30 | `Phase2AlvinA1` | Alvin | checkout | A1: MySQL `model_runs` (`sql/03_model_runs.sql`, CONTRACTS §5 verbatim) and the `mysql-migrate` one-shot that applies `sql/03+` to existing volumes on every `up`. Unblocks R1 (#18), K1, K2, then S3 |
| 2026-11-30 | `Phase2SlavaS0` | Slava | checkout | S0: puller collects trades from Data API v2 (`/v2/trades`, `condition_id` filter, cursor paging, limit 1000); same JSONL format and `record_id`; 10 pytest tests in `scripts/tests/` |
| 2026-11-30 | `Phase2SlavaS0` (#20) | Slava | PR opened | 10 tests pass; live backfill got 19 v2 trades with the same record format and `record_id`. Stack-level acceptance still to run on a VM that fits the stack |
| 2026-11-30 | `Phase2SlavaS0` (#20) | Slava | verified | Stack acceptance passed: live v2 trades reach Cassandra (`max(traded_at)` 2026-11-30 23:50 UTC); 24 h backfill 1,206 trades, per-market Cassandra counts match |
| 2026-11-30 | `Phase2SlavaS1` | Slava | checkout | S1: consumer retries Kafka, Cassandra and MySQL with 1–60 s backoff instead of crash-looping; keeps and retries a batch while a store is down, commits only after it's written. Acceptance passed on the `pmtest` stack (no restarts, LAG 0); 7 pytest tests in `streaming/tests/` |
| 2026-11-30 | `Phase2SlavaS1` (#21) | Slava | PR opened | All S1 acceptance checks pass on the local stack; 7 tests pass |
| 2026-11-30 | `Phase2SlavaS2` | Slava | checkout | S2: `collect --target-active` replaces stopped markets after each status refresh (new markets, new events, ending ≥48 h out); stopped markets get no more records or status checks. Live: registry back to 10 active, 9/10 snapshots valid; 7 pytest tests |
| 2026-11-30 | `Phase2SlavaS2` (#22) | Slava | PR opened | Tests pass; live registry back to 10 active markets. 48 h end-date filter on rotation picks needs Roshit's OK |
| 2026-12-01 | `Phase2AlvinA3` | Alvin | checkout | A3: final architecture diagram (`Assignments/phase-02/deliverables/architecture-final.drawio/.svg/.png`), drawn from `docker-compose.yml` on main plus open PR branches (#18 spark-scorer, A1 mysql-migrate, #20, #21, #24, #25). Hadoop (HDFS/YARN) dashed as future work; scheduler (S3) and hdfs-archiver (S4) not drawn (no code yet). Replaces the Phase 1 image on slide 3 (#27) |
| 2026-12-01 | `Phase2AlvinA3` (#29) | Alvin | PR opened | A3 final architecture diagram (.drawio/.svg/.png) ready for Roshit's review |
| 2026-12-01 | `Phase2KevinK1` | Kevin | checkout | K1: Model page (elbow, chosen k, cluster shares, run history) from `model_runs`, `run_id` on window details, "reviewer agreement rate" wording, seeded runs; seed now stores real JSON. Built on `Phase2AlvinA1` (A1 not on `main` yet); 11 tests pass |
| 2026-12-01 | `Phase2KevinK1` (#24) | Kevin | PR opened | Merge after A1 (carries `Phase2AlvinA1` until then) |
| 2026-12-01 | `Phase2KevinK2` | Kevin | checkout | K2: health page stages 1b consumer lag, 4 Spark model runs, 5 HDFS, 6 YARN (⚪ Not running without the `hadoop` profile); stdlib REST probes, kafka-python 3 lag; 26 tests pass. Built on `Phase2KevinK1` |
| 2026-12-01 | `Phase2KevinK2` (#25) | Kevin | PR opened | Merge after A1 and K1 (#24) |
| 2026-12-01 | `Phase2KevinK3` | Kevin | checkout | K3: `scripts/e2e_check.py` (7 stages, `--flagged` for the demo) and `docs/demo-runbook.md`, README current status and architecture. Live v2 trades + a Spark local run (k=4, 192 windows, 3 flagged) on this VM; e2e PASS, HDFS SKIP. Built on K2 + R1 + S0 + S1 (S2 conflicts with S0 in the puller) |
| 2026-12-01 | `Phase2KevinK3` (#26) | Kevin | PR opened | Merge last: after A1, R1 #18, S0 #20, S1 #21, K1 #24, K2 #25 |
| 2026-12-01 | `Phase2KevinK4` | Kevin | checkout | K4: presentation outline (10 slides, 10:00, every member speaks, rubric map), word-for-word demo script with backups and screenshot list, 12-question Q&A. PowerPoint by Roshit. Built on `Phase2KevinK3` |
| 2026-12-01 | `Phase2KevinK4` (#27) | Kevin | PR opened | Merge after K3 (#26) |
| 2026-12-01 | `Phase2AlvinA1` (#28) | Alvin | PR opened | A1: MySQL `model_runs` table and `mysql-migrate` one-shot ready for Roshit's review |
| 2026-12-02 | `Phase2AlvinA1` (#28) | Roshit | merged | A1 on `main`; `mysql-migrate` applied `03_model_runs.sql` on the demo VM's existing volume |
| 2026-12-02 | `Phase2RoshitR1` (#18) | Roshit | review fixes | Merged A1; `spark-scorer` depends on `mysql-migrate`; flags replaced only within the scored period; `--min-trades 3`; abandoned runs closed; `traded_at` range pushed down. Acceptance re-run on the demo VM |
| 2026-12-02 | `Phase2RoshitS3` | Roshit | checkout | S3 (scheduled Spark scoring) taken over from Slava to balance the load: `scripts/schedule_scorer.sh` + `scheduler` service; stores get `restart: unless-stopped` |
| 2026-12-02 | `Phase2RoshitS3` | Roshit | PR opened | S3 acceptance on the demo VM: runs every 3 min in test (succeeded, k=4, 864 windows, 16 flagged), manual run during a scheduled one exits 75, peak 866 MiB, stop 0.3 s, pruning keeps MODEL_KEEP_RUNS. Merged without a teammate review (Roshit's call, deadline day) |
| 2026-12-02 | `Phase2RoshitR1` (#18) | Roshit | merged | R1 Spark MLlib scorer on `main` (review fixes in) |
| 2026-12-02 | `Phase2SlavaS0` (#20 via #30) | Roshit | merged | S0 Data API v2 trades on `main`; 10 tests pass |
| 2026-12-02 | `Phase2SlavaS1` (#21 via #31) | Roshit | merged | S1 consumer retries on `main`; 7 tests pass |
| 2026-12-02 | `Phase2SlavaS2` (#22 via #32) | Roshit | merged | S2 market rotation on `main` (48 h end-date filter accepted); conflict with S0 resolved keep-both; 17 puller tests pass. Live: `rotation: added 7 market(s)`, `10/10 snapshots valid` |
| 2026-12-02 | `Phase2KevinK1` (#24 via #33) | Roshit | merged | K1 Model page on `main`; 11 dashboard tests pass |
| 2026-12-02 | `Phase2KevinK2` (#25 via #34) | Roshit | merged | K2 health probes on `main`; 26 dashboard tests pass |
| 2026-12-02 | `Phase2KevinK3` (#26 via #35) | Roshit | merged | K3 `e2e_check.py` and demo runbook on `main` |
| 2026-12-02 | `Phase2KevinK4` (#27 via #36) | Roshit | merged | K4 presentation outline, demo script and Q&A on `main` |
| 2026-12-02 | `Phase2AlvinA3` (#29 via #37) | Roshit | merged | A3 diagram on `main` as the interim final; Alvin asked for the scheduler node, 11 services, the trade floor, the footer wording and a `.vsdx` by noon CT |
| 2026-12-02 | `Phase2RoshitS3` (#38) | Roshit | merged | S3 scheduler on `main`; stack redeployed from `main`: 11 services, stores `restart: unless-stopped` |
| 2026-12-02 | `Phase2RoshitR3` (#19) | Roshit | merged | R3 final BRD on `main`: .md, .docx, .pdf (1 page) |
| 2026-12-02 | `Phase2SlavaS5` (#23 via #39) | Roshit | merged | S5 debrief on `main` with Kevin's review corrections (300 words, ½ page) |
| 2026-12-02 | `17NovPhase2Reqs` (#16) | Roshit | merged | Marked merged by GitHub: its docs reached `main` with A1 |
| 2026-12-02 | `Phase2RoshitWrapup` | Roshit | PR opened | Wrap-up: README status, runbook re-timed on the demo VM, presentation docs (scheduler, trade floor), dashboard caption wording, final deck (.pptx/.pdf) in deliverables |
| 2026-12-02 | `Phase2RoshitA3edit` | Roshit | checkout | A3 diagram cleanup: removed the Hadoop future-work box (YARN, HDFS, F17–F19) and its legend entries, the OPEN line, the "Not drawn" line and the subtitle under the title (.drawio/.svg/.png) |
| 2026-12-02 | `Phase2RoshitA3edit` (#42) | Roshit | PR opened | A3 diagram cleanup ready; merged at Roshit's request, reviewed on GitHub after merge |
| 2026-12-02 | `Phase2RoshitA3edit` (#42) | Roshit | merged | A3 diagram cleanup on `main` |
| 2026-12-02 | `Phase2RoshitA3pdf` | Roshit | checkout | A3 diagram as PDF: `architecture-final.pdf` (vector, rendered from the .svg) |

## Next up

Phase 1 catch-up (due Oct 28), in merge order:

- [x] Merge PR #5 `sql/initial-schema` (MySQL `markets`/`flagged_windows`, Cassandra `trades_by_market`/`snapshots_by_market`)
- [x] Open and merge a PR for `kafka/initial-setup` (`apache/kafka` image, test producer/consumer)
- [x] `sql/integration-fixes`: restore the columns the dashboard and scorer use (`rules_text`, `trade_count`, `volume`, `z_score_volume`)
- [x] `infra/compose-services`: Python image and services (puller, loader, consumer, dashboard, scorer), Kafka/Cassandra init, memory caps
- [x] `ingestion/file-loader`: publish puller files to Kafka
- [x] `streaming/cassandra-mysql-sink`: Kafka → Cassandra trades/snapshots and MySQL markets
- [x] `spark/cassandra-source`: scorer reads trades from Cassandra, writes the new `flagged_windows`
- [x] Merge PR #6 `Dashboard`: multi-page Streamlit app (overview, drill-down, validation, health)
- [x] `dashboard/demo-polish` (supersedes `dashboard/pipeline-view`, which can be closed): every pipeline stage on the Pipeline health page
- [ ] Paperwork: business requirements into Word, diagram labels and `.vsdx`, pitch with one trade traced end to end

Phase 2 (due Dec 2, 6 pm CT). Briefs, contracts and waves: [`Assignments/phase-02/`](Assignments/phase-02/README.md).

- [x] Wave 0: A1 (Alvin), S0 (Slava)
- [x] Wave 1: R1 (Roshit), S1, S2 (Slava), K1, K2 (Kevin). A2 (Hadoop profile) is future work
- [x] Wave 2: S3 (scheduler; done by Roshit), K3 (Kevin). R2 and S4 are future work (no ≥10 GB Intel/AMD VM)
- [x] Wave 3: R3 final BRD (Roshit), S5 debrief (Slava), K4 presentation docs (Kevin); A3 diagram merged as interim
- [ ] A3 follow-up (Alvin, by noon CT Dec 2): scheduler node, 11 services, trade floor, footer wording, `.vsdx`
- [ ] Dry run with all four (4 pm CT Dec 2); upload BRD (.docx + .pdf), diagram, debrief to D2L by 6 pm CT
- [x] Demo VM named: Roshit's (aarch64, 7.2 GB + 4 GB swap), Spark local mode
