# Slava: Phase 2 report log

Append one entry per agent turn, newest at the bottom, then commit it together with that turn's work. The format and rules are in [`../README.md`](../README.md#reporting-after-every-turn-write-a-report-entry-and-commit). The brief is [`../slava.md`](../slava.md).

<!-- Example:
### 2026-11-20 14:05 CT · S1 · in progress
- Did: …
- Verified: `command` → key output line
- Files: …
- Next: …
- Contract questions / blockers: none
-->

### 2026-11-30 14:49 CT · S0 · in progress
- Did: branch `Phase2SlavaS0` from `origin/17NovPhase2Reqs` + `origin/main` (STATUS.md Log conflict resolved by keeping both sides in date order). `fetch_trades` now calls `/v2/trades` with `condition_id`, `limit=1000` and cursor paging, capped at `TRADES_MAX_PAGES` (10) pages with the old warning. `trade_record` and `Collector.collect_trades` read v2 field names; `record_id` uses the same identity fields in the same order; v2 profile fields added to `TRADE_PROFILE_FIELDS`. 10 pytest tests in `scripts/tests/test_trades_v2.py`, with a real v1-era record as fixture. "API v2" note in the spec's Implementation notes.
- Verified:
  - `curl https://data-api.polymarket.com/trades?limit=1` → HTTP 410; `/v2/trades?limit=1001` → 400, `limit=1000` → 200 (probed 2026-11-30)
  - `docker compose run --rm --no-deps --entrypoint python puller -m pytest -q -p no:cacheprovider scripts/tests` → `10 passed in 0.14s`; the same tests against the v1 code → `8 failed, 2 passed`
  - `test_record_id_matches_v1_for_the_same_trade`: the v1 record's trade, renamed to v2 fields, hashes to the same `record_id` (`trade:eb0a631a…`) and gives an identical record apart from `raw_trade`
  - Live, into a scratch outdir inside the container (not `data/`): `backfill --hours 1` → `backfill 6374349ab9e94d578f2575e23e29bbc5: 19 trades -> …backfill.jsonl`; first record valid, usual keys, `traded_at` 2026-11-30T19:52:32Z. `collect --cycles 2` → `0 new trades`, no "failed": only 1 of 10 registry markets is still active (7 went active → stopped in this run), which S2 fixes
- Not yet run: the stack-level acceptance (`docker compose restart puller`, Cassandra `max(traded_at)`, the 24 h backfill into `data/`). This VM has 3.3 GB RAM, below the 7 GB the stack is sized for
- Files: `scripts/pull_polymarket.py`, `scripts/tests/test_trades_v2.py`, `scripts/tests/fixtures/trade_v1_reference.json`, `docs/polymarket-data-puller-spec.md`, `STATUS.md`, this report
- Next: run the stack-level acceptance on a VM that fits the stack, then open the PR
- Contract questions / blockers: none in the contract; this VM is too small for the full stack

### 2026-11-30 14:51 CT · S0 · in progress
- Did: merged `origin/17NovPhase2Reqs` and `origin/main` (both already up to date), pushed `Phase2SlavaS0`, opened PR #20 "ingestion: collect trades from Data API v2 (S0)"
- Verified: `gh pr create ...` → https://github.com/roshitniraula/project-641/pull/20
- Files: `STATUS.md` (PR opened row), this report
- Next: run the stack-level acceptance (puller restart, Cassandra `max(traded_at)`, 24 h backfill) on a VM that fits the stack, paste the results here, then mark S0 done
- Contract questions / blockers: none
- Human check: tell Roshit and Kevin that live trades are back (v2), and ask Roshit to run the stack acceptance or compare with his S0 draft

### 2026-11-30 17:27 CT · S1 · in progress
- Did: branch `Phase2SlavaS1` from `origin/17NovPhase2Reqs` + `origin/main` (STATUS.md Log conflict resolved by keeping both sides in date order). `streaming/consumer.py`: `Sink.connect(backoff)` opens Cassandra (session + prepared statements) and MySQL (`SELECT 1`, now with `pool_pre_ping`), retrying forever with 1, 2, 4 … s backoff capped at `STORE_RETRY_MAX_SECONDS`; it logs `store not ready (<type>: <msg>); retrying in <n>s`, then `stores connected`. `write_until_done()` keeps a batch that fails with a store-unavailable error (the brief's list), pauses the partitions, polls about once a second while waiting (records a rebalance hands it are rewound with `seek`, never skipped), reconnects, retries the same batch, then resumes. Commit only after the write; `CommitFailedError` is logged, not fatal. Other errors raise as before. Kafka startup gets the same backoff: kafka-python 3.0.11 has no `NoBrokersAvailable` and raises `KafkaTimeoutError: Unable to bootstrap from [...]` after 30 s, so both are caught. `KAFKA_CONSUMER_GROUP` and `STORE_RETRY_MAX_SECONDS` added to `.env.example` and the shared `x-python.environment` block. README: write-failure sentence rewritten, new "Restarts and outages" section. 7 pytest tests in `streaming/tests/` with fake Kafka and stores.
- Verified (compose project `pmtest`, services kafka, cassandra, mysql, consumer, loader, puller; this VM now has 7.4 GB):
  - `docker compose config consumer | grep -E 'STORE_RETRY|MYSQL_HOST'` → `MYSQL_HOST: mysql`, `STORE_RETRY_MAX_SECONDS: "60"`
  - `python -m pytest -q streaming/tests` (python image) → `7 passed`
  - Startup outage: `stop cassandra`, `restart consumer` → RestartCount `0` before and `0` after 60 s; `grep -c "store not ready"` → `7` (1, 2, 4, 8, 16, 32, 60 s, `UnresolvableContactPoints`)
  - `start cassandra; sleep 150` → `stores connected`, `consumer started`, `wrote 0 markets, 0 trades, 40 snapshots` (the backlog), then a write every 30 s
  - Mid-run outage: `stop cassandra; sleep 45` → consumer `Up 4 minutes`, restarts `0 -> 0`; log `write failed, store unavailable (NoHostAvailable: ...); keeping the batch, retrying in 1s`, then `store not ready` 2 … 32 s
  - `start cassandra; sleep 120` → `stores connected`, `wrote … 10 snapshots`, `wrote … 20 snapshots`; `kafka-consumer-groups.sh --describe --group polymarket-sink` → LAG 0 on all 9 partitions
- Not covered on the stack: trades (this branch still has the v1 puller, so the outage batches were snapshots; S0 is PR #20), an outage longer than `max_poll_interval_ms` (300 s; the keep-alive poll is unit-tested), and a MySQL outage (same code path, `OperationalError`)
- Files: `streaming/consumer.py`, `streaming/tests/test_consumer_retry.py`, `streaming/README.md`, `.env.example`, `docker-compose.yml` (`x-python.environment` only), `STATUS.md`, this report
- Next: push, open the PR
- Contract questions / blockers: none

### 2026-11-30 17:30 CT · S1 · done
- Did: pushed `Phase2SlavaS1`, opened PR #21 "streaming: retry store connections instead of crash-looping (S1)"
- Verified: `gh pr create ...` → https://github.com/roshitniraula/project-641/pull/21
- Files: `STATUS.md` (PR opened row), this report
- Next: S2 (market rotation) on `Phase2SlavaS2`
- Contract questions / blockers: none
### 2026-11-30 17:40 CT · S2 · in progress
- Did: branch `Phase2SlavaS2` from `origin/17NovPhase2Reqs` + `origin/main` (STATUS.md Log conflict, both sides kept). `scripts/pull_polymarket.py`: discovery loop moved into `find_markets(session, limit, order, max_per_event, exclude_market_ids, exclude_event_ids, ends_after)`; `cmd_discover` calls it with no exclusions. `collect --target-active N` (default `$PULLER_MARKETS`, 10; 0 = off). `Collector.rotate()` runs after every `refresh_status()`, tops the active count back up to N excluding every registry `market_id` (and every registry `event_id` when `max_per_event` is 1), appends entries with `status` active and `added_at`, starts their trade cursor one interval back, saves atomically, and logs `rotation: added <n> market(s): <ids>`. A discovery error or short result is a WARNING. `refresh_status` checks only active markets; `collect_snapshots` writes no records for stopped markets. Also, the trade de-dup window now ignores stopped markets' cursors (it never shrank once a market stopped). Compose: puller command gets `--target-active $${PULLER_MARKETS}`, `PULLER_MARKETS` moved into `x-python.environment`, and the puller's own `environment:` is gone. Spec "Implementation notes": new "Market rotation" item. 7 pytest tests in `scripts/tests/test_market_rotation.py`.
- **Beyond the brief:** rotation skips markets ending in less than 48 h (`ROTATION_MIN_HOURS_TO_END`). The first live run without it picked 6 of 9 from tonight's NBA/NFL props and "BTC on Nov 30" (one already 21 h past its end date). Their books were one-sided (`5/10 snapshots valid`) and they would stop within hours. `discover` is unchanged.
- Verified:
  - `docker compose config puller | grep -E 'PULLER_MARKETS|DATA_DIR'` → `DATA_DIR: data`, `PULLER_MARKETS: "10"` (and `KAFKA_BOOTSTRAP_SERVERS` now reaches the puller too)
  - `docker compose run --rm --no-deps --entrypoint python puller -m pytest -q -p no:cacheprovider scripts/tests` → `7 passed`. Against the pre-S2 puller, the (d) discover test passes and the 5 rotation/snapshot tests fail
  - Live (`pmtest`, registry restored to its pre-S2 state: 1 active, 9 stopped): `rotation: added 9 market(s): 3215005, 2467206, 679018, 4370931, 2243296, 716823, 3399468, 561229, 2363826` (end dates Dec 9 2026 to Nov 2028); registry active `10` of 19; `cycle 5: 9/10 snapshots valid` (716823 has no bids)
  - MySQL, for the 19 registry markets: active 10, stopped 9, all 19 match the registry. The table as a whole shows active 17: 6 rows left over from the discarded pre-filter run, plus 562828, which was already in this local DB. Roshit's VM won't have them
- Not covered: trades for the new markets (this branch has the v1 puller, so `trades request failed: HTTP 410`; S0 is PR #20). S0 and S2 both edit `pull_polymarket.py` (different functions) and `x-python.environment` (S1 too); whichever merges second needs a keep-both merge
- Files: `scripts/pull_polymarket.py`, `scripts/tests/test_market_rotation.py`, `docker-compose.yml`, `docs/polymarket-data-puller-spec.md`, `STATUS.md`, this report
- Next: push, open the PR
- Contract questions / blockers: the 48 h end-date filter is my addition; Roshit to confirm

### 2026-11-30 17:42 CT · S2 · done
- Did: pushed `Phase2SlavaS2`, opened PR #22 "ingestion: replace markets that stop trading (S2)"
- Verified: `gh pr create ...` → https://github.com/roshitniraula/project-641/pull/22
- Files: `STATUS.md` (PR opened row), this report
- Next: S0 stack acceptance; reviews of #18 and #19; S5 debrief; S3 once R1 merges
- Contract questions / blockers: Roshit to confirm the 48 h end-date filter
- Human check: tell Roshit the live registry needs no manual `discover` anymore; the puller refills it on its own
### 2026-11-30 17:54 CT · S0 · done
- Did: ran the stack-level acceptance on the local stack (compose project `pmtest`: kafka, cassandra, mysql, loader, consumer, puller; this VM now has 7.4 GB). The registry was the one S2's rotation had refilled (10 active, 9 stopped), so the puller ran S0's code against live markets
- Verified:
  - `docker compose run --rm --no-deps --entrypoint python puller -m pytest -q -p no:cacheprovider scripts/tests` → `10 passed`
  - `docker compose up -d puller && sleep 120` (up rather than restart: the container had been created from another branch's compose file); `grep -E "new trades|trades request failed"` → `cycle 1: 9/19 snapshots valid; 1 new trades`, then `0 new trades` for cycles 2–4; no "failed"
  - newest trades file `data/outbox/processed/trades_04e26f57…_000001.jsonl`: `record_type` trade, `record_id` `trade:cd1af192…`, market 3399468, `traded_at` 2026-11-30T23:50:33.000Z, `valid` true, the usual keys; `raw_trade` has the v2 fields (`condition_id`, `token_id`, `outcome_index`, `proxy_wallet`, …)
  - `cqlsh -e "SELECT max(traded_at) FROM trades_by_market"` → `2026-11-30 23:50:33.000000+0000` (today, about 1 min before it was collected)
  - `backfill --hours 24 --outdir data` → `backfill 80989fceb8634947b25cb187c1c987ab: 1206 trades -> data/outbox/ready/trades_80989fceb8634947b25cb187c1c987ab_backfill.jsonl` (no failures; 10 active markets with 0–397 trades each, stopped markets 0). The loader processed it and the consumer wrote 222 + 527 + 299 trades within seconds. Per-market Cassandra counts equal the backfill counts (3215005: 397, 679018: 164, 3399468: 184, which includes the live trade above, stored once)
- Files: this report, `STATUS.md`
- Next: S0 is done. Remaining: reviews of #18 and #19, S5, S3 once R1 merges
- Contract questions / blockers: none
- Human check: tell Roshit and Kevin that live trades are back (v2), including the 24 h backfill
### 2026-11-30 18:33 CT · S5 · done
- Did: branch `Phase2SlavaS5` from `origin/17NovPhase2Reqs` + `origin/main` (STATUS.md Log conflict, both sides kept). Precondition per README update 2026-11-29: R3 PR #19 is open (approved 2026-11-30). Gathered facts from the report logs (Roshit's R1/R3 entries on his branches; Alvin's and Kevin's logs have no entries yet), the STATUS.md Decisions and Log, `git log --since=2026-09-01 --no-merges` and `Assignments/phase-01.md`. Wrote `Assignments/phase-02/deliverables/debrief.md` with the brief's three headings and one concrete change each for scope, technology and topic. Components are named, people aren't. Added `debrief.py` (python-docx), which builds `debrief.docx` from the .md.
- Sources for each claim: replay/no duplicates (streaming README), 24 h backfill (my S0 entry: 1,206 trades), one Python image (Decision 2026-10-22), six PRs on Oct 28 and 18.5k trades → 15 flags (Log, #6 and #9–#13), Spark parity 2.29e-14 / 1.39e-13 (Roshit R1 entry), approved as-is Oct 22 (Decision 2026-10-22), 7 GB/no swap and ARM vs amd64 Hadoop images (Decision 2026-11-29), v1 retired Nov 5 and 7 of 10 markets stopped (Slava brief), consumer crash-loop (Slava brief, fixed in S1), pandas stand-in until Nov 28 (Roshit R1 entry), Hadoop settled three days before the deadline (README update 2026-11-29), same-day markets (my S2 entry)
- Verified:
  - `wc -w Assignments/phase-02/deliverables/debrief.md` → `298`
  - `docker compose run --rm --no-deps --entrypoint sh puller -c "pip install --user -q python-docx && python Assignments/phase-02/deliverables/debrief.py"` → `wrote Assignments/phase-02/deliverables/debrief.docx`
  - LibreOffice headless with Carlito (Calibri metrics) `--convert-to pdf` → 1 page, text ends at 444 of 792 pt (57% of the text area) at 10 pt Calibri
- Caveat: written on 2026-11-30, while S0–S2 and R1/R3 are open PRs and S3 isn't started. "The v2 fix on Nov 30" refers to PR #20. If S3 lands before Dec 2, the debrief can mention scheduled scoring
- Files: `Assignments/phase-02/deliverables/debrief.{md,py,docx}`, `STATUS.md`, this report
- Next: PR; then S3 once R1 (#18) merges
- Contract questions / blockers: none
- Human check: Roshit, Alvin and Kevin, please read the debrief and confirm it (or send corrections) before Dec 2

### 2026-11-30 18:34 CT · S5 · done
- Did: opened PR #23 "docs: project debrief (S5)"
- Verified: `gh pr create ...` → https://github.com/roshitniraula/project-641/pull/23
- Files: `STATUS.md` (PR opened row), this report
- Next: S3 once R1 (#18) is on `main`
- Contract questions / blockers: none
