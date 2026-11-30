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
