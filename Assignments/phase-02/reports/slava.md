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
