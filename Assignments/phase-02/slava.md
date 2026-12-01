# Slava: streaming hardening, market rotation, scheduling, HDFS archive and the debrief

> **Update 2026-11-29:** read the README's ["Update 2026-11-29"](README.md#update-2026-11-29-read-this-first) first. It overrides this file where they differ: new dates and preconditions, Hadoop/YARN is a stretch goal, and Spark local mode is the ML layer.

**Owner:** Slava (Viacheslav Sotov, GitHub `viacheslav-sotov`). Area: `streaming/`, `ingestion/`, the puller's market selection, the scheduler.
**Tasks:** S0 (wave 0, urgent), S1 and S2 (wave 1), S3 and S4 (wave 2), S5 (wave 3).
**Report log:** [`reports/slava.md`](reports/slava.md).

## Read first, in this order

1. [`AGENTS.md`](../../AGENTS.md), [`README.md`](README.md) in this folder, [`CONTRACTS.md`](CONTRACTS.md): §1, §2, §4, §6 (the `submit.sh` exit codes) and §8 matter most here.
2. [`streaming/README.md`](../../streaming/README.md) and [`streaming/consumer.py`](../../streaming/consumer.py).
3. [`ingestion/README.md`](../../ingestion/README.md) and [`ingestion/producer.py`](../../ingestion/producer.py), the loader.
4. [`scripts/pull_polymarket.py`](../../scripts/pull_polymarket.py): `cmd_discover`, `is_tradeable`, `registry_entry`, and the `Collector` class (`run_cycle`, `refresh_status`). Also read [`docs/polymarket-data-puller-spec.md`](../../docs/polymarket-data-puller-spec.md).

## The problem

The pipeline works, but it's fragile and doesn't run by itself. Three things broke:

- **No new trades since Nov 5.** Polymarket retired Data API v1: `GET https://data-api.polymarket.com/trades` now returns HTTP 410 with `{"error":"Data API v1 has been retired","migration":"https://data-api.polymarket.com/v2/"}`. `data/logs/collector.log` shows the first failure at 2026-11-05T00:40Z. Without trades the scorer has nothing to score, so S0 comes first.

- The consumer **crash-loops** when Cassandra isn't up yet. `Sink()` throws `cassandra.UnresolvableContactPoints`, and Docker restarts it forever.
- The puller's markets **died**: 7 of the 10 picked in October now return "market not trading". `refresh_status()` marks them stopped but never replaces them, so the data dries up.

Phase 2 also needs **scheduled jobs**, one of the course topics: the Spark scorer must run every 15 minutes without anyone typing a command. And the raw puller files should be **archived in HDFS** on the Hadoop profile.

Your tasks make the platform run on its own and survive restarts. That's the "event streaming" and "integration" part of the Platform Complexity row, and what the live demo depends on.

## Hard rules

- **You may edit:**
  - `streaming/**`, `ingestion/**`
  - `scripts/pull_polymarket.py` and `scripts/tests/**`. Roshit owns the puller and grants this for S0 and S2 only.
  - `scripts/schedule_scorer.sh` (new, S3)
  - `docs/polymarket-data-puller-spec.md` (its "Implementation notes" section only)
  - in `docker-compose.yml`: the `puller` command line and its environment fix (S2), `scheduler` (S3), `hdfs-archiver` (S4), `mem_limit` on `consumer`, and new lines in the shared `x-python.environment` / `x-spark.environment` blocks (CONTRACTS §1 "Environment")
  - your variables in `.env.example`
  - `Assignments/phase-02/deliverables/debrief.*` (S5)
  - your report, and your rows in `STATUS.md`
- **Don't edit** `spark-jobs/`, `docker/spark/`, `docker/hadoop/`, `sql/`, `dashboard/`, `docs/course/*` or `docs/proposal/*`.
- **Keep the consumer at-least-once and idempotent:**
  - commit Kafka offsets only after the batch is written
  - never drop a valid record because a store is down
  - keep the existing skip-bad-records behaviour for records that can never be written
- **Don't change the file format** of the puller's JSONL records or the registry's existing fields. Adding fields is fine.
- **Framing:** a flag is "statistically unusual, worth review", never manipulation. No AI attribution. Never merge into `main`; Roshit reviews. Branch and PR mechanics: README "Branches and PRs".

---

## S0 (wave 0, urgent): Collect trades from Data API v2

**Branch:** `Phase2SlavaS0`. **PR title:** `ingestion: collect trades from Data API v2 (S0)`.
**Precondition:** none (Step 0 in the README still applies). Start as soon as you can: R1's live data, S3 and K3 all need fresh trades.

> **Heads-up (README "Known risks"):** `STATUS.md` Next up lists only A1 in wave 0, but S0 is wave 0 too. You also carry 6 tasks; if you fall behind, ask Roshit to move S5.

### What v2 looks like (checked 2026-11-19)

- Endpoint `GET https://data-api.polymarket.com/v2/trades`. It returns `{"data": [...], "pagination": {"limit", "offset", "has_more", "next_cursor"}}`, newest first.
- **Filter:** `condition_id=<id>[,<id>...]`. Comma-joined works; `market` is rejected. Page size is `limit`, and the next page is `cursor=<next_cursor>`. Check the maximum `limit` yourself and keep `TRADES_PAGE_SIZE` within it.
- **Field renames, v1 → v2:** `proxyWallet` → `proxy_wallet`, `asset` → `token_id`, `conditionId` → `condition_id`, `transactionHash` → `transaction_hash`, `outcomeIndex` → `outcome_index`, `profileImage` → `profile_image`, `profileImageOptimized` → `profile_image_optimized`. `side`, `price`, `size`, `timestamp` (epoch seconds), `outcome`, `name`, `pseudonym` and `bio` are unchanged.

### Steps

1. In `scripts/pull_polymarket.py`, change `fetch_trades` to v2:
   - the `/v2/trades` path, the `condition_id` filter, and `cursor` paging
   - stop when `has_more` is false or the last trade is older than `oldest`
   - replace the offset cap with a page cap that logs the same warning
   - keep `parse_float=str`, so prices and sizes stay as the API's exact decimal text
2. Change `trade_record` to read the v2 field names. **The JSONL record format must not change:** same keys, same meanings, `asset_id` from `token_id`, and so on.
   - Compute `record_id` from the same identity fields in the same order (`transaction_hash`, `token_id`, `side`, `price`, `size`, `timestamp`, `proxy_wallet`), so a trade keeps the id it would have had under v1.
   - Add the v2 snake_case profile fields to `TRADE_PROFILE_FIELDS`, so `raw_trade` still drops profile data.
3. `cmd_backfill` uses `fetch_trades`, so check it works too.
4. **Tests:** `scripts/tests/test_trades_v2.py` (pytest), with `request_json` monkeypatched to serve a 2-page v2 fixture. Test that:
   - (a) the cursor is followed and paging stops at `oldest`
   - (b) the records have exactly the same keys as a v1-era record (take one line from `data/outbox/processed/trades_*.jsonl` as the reference)
   - (c) `record_id` is stable for the same trade
5. Add an "API v2" note to the spec's "Implementation notes", with the date and the 410 evidence.

### Acceptance

```
docker compose run --rm --no-deps --entrypoint python puller -m pytest -q -p no:cacheprovider scripts/tests   # all pass
docker compose restart puller && sleep 120
docker compose logs --since 120s puller | grep -E "new trades|trades request failed" | tail -3   # "N new trades", no "failed"
ls -t data/outbox/ready/trades_*.jsonl data/outbox/processed/trades_*.jsonl 2>/dev/null | head -1 | xargs head -1 | python3 -m json.tool | head -25   # a valid v2-era record with the usual keys
docker compose exec cassandra cqlsh -k polymarket -e "SELECT max(traded_at) FROM trades_by_market"   # today's date, once the loader and consumer have caught up (S1 may be needed if the consumer is crash-looping: docker compose up -d first)
```

Then backfill a day of history for the scorer: `docker compose run --rm --no-deps puller python scripts/pull_polymarket.py backfill --hours 24 --outdir data`, and paste its `backfill <run>: N trades -> <path>` log line.

**Done when** fresh trades flow into Cassandra and the PR is open. Add `Human check: tell Roshit and Kevin that live trades are back`.

---

## S1 (wave 1): Consumer retries store connections instead of crash-looping

**Branch:** `Phase2SlavaS1`. **PR title:** `streaming: retry store connections instead of crash-looping (S1)`.
**Precondition:** none.

### Steps

1. In `streaming/consumer.py`:
   - **Connect with backoff.** Give `Sink` a `connect()` method that opens Cassandra (`Cluster(...).connect(keyspace)` plus the prepared statements) and MySQL (create the engine and run `SELECT 1`).
     - On any exception, log `store not ready (<type>: <msg>); retrying in <n>s` at WARNING and sleep: 1, 2, 4 … seconds, capped at `STORE_RETRY_MAX_SECONDS` (default 60).
     - Retry forever, and log `stores connected` once it succeeds.
   - **Retry failed writes.** In the main loop, if `sink.write(by_topic)` raises a **store-unavailable error**, don't commit, and don't let the process die.
     - Store-unavailable means: `cassandra.cluster.NoHostAvailable`, `cassandra.OperationTimedOut`, `cassandra.Unavailable`, `cassandra.WriteTimeout`, `cassandra.UnresolvableContactPoints`, and SQLAlchemy `OperationalError` / `InterfaceError`. Anything else (for example `DataError` or `InvalidRequest`) raises as today, because retrying it would stall the consumer forever.
     - Log the failure, back off with the same schedule, call `sink.connect()` again, and retry **the same `by_topic` batch** until it's written.
     - **Stay in the consumer group while retrying:** call `consumer.pause(*consumer.assignment())` before the first retry and `consumer.poll(timeout_ms=0)` between retries, then `consumer.resume(...)` after the write succeeds. Otherwise a retry longer than `max_poll_interval_ms` (300 s) gets the consumer evicted.
     - Then commit. If the commit raises `CommitFailedError` (a rebalance happened), log it and continue: the batch will be redelivered and the writes are idempotent. Records that `decode()` already rejected stay skipped, as today.
     - Reset the backoff to 1 s after any success.
   - **Kafka startup:** creating `KafkaConsumer` while Kafka is down (`NoBrokersAvailable`) gets the same backoff.
2. Add `STORE_RETRY_MAX_SECONDS=60` to `.env.example` with a comment. Also add `KAFKA_CONSUMER_GROUP=polymarket-sink`, which the consumer already reads but `.env.example` doesn't list. Wire both into the shared `x-python.environment` block as `${VAR:-default}`, not a `consumer`-level `environment:` (CONTRACTS §1 "Environment"). Check with `docker compose config consumer | grep -E 'STORE_RETRY|MYSQL_HOST'`.
3. Update `streaming/README.md`. Rewrite the line that says a failed write makes the process exit and Compose restart it, and add a "Restarts and outages" section describing the new behaviour and how to verify it.

### Acceptance

```
docker compose up -d && sleep 60 && docker compose ps consumer                    # Up
docker compose stop cassandra
docker compose restart consumer; sleep 5; R0=$(docker inspect -f '{{.RestartCount}}' polymarket-consumer)
sleep 60; docker inspect -f '{{.RestartCount}}' polymarket-consumer               # equals $R0: no crash loop
docker compose logs --since 70s consumer | grep -c "store not ready"              # 2 or more
docker compose start cassandra; sleep 150
docker compose logs --since 150s consumer | grep -E "stores connected|wrote "    # both appear
# Mid-run outage: stop Cassandra while the consumer is running and the puller keeps producing
docker compose stop cassandra; sleep 45; docker compose ps consumer               # still Up
docker compose start cassandra; sleep 120
docker exec polymarket-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group polymarket-sink   # LAG 0 (or falling) on every partition
```

**Done when** all of the above match and the PR is open.

---

## S2 (wave 1): The puller replaces markets that stop trading

**Branch:** `Phase2SlavaS2`. **PR title:** `ingestion: replace markets that stop trading (S2)`.
**Precondition:** none.

### Steps

1. **Refactor the discovery loop.** Move the loop out of `cmd_discover` into `find_markets(session, limit, order, max_per_event, exclude_market_ids=(), exclude_event_ids=())`, which returns registry entries. `cmd_discover` calls it with empty exclusions, so its behaviour and output are unchanged.
2. **Add `--target-active N` to `collect`.** It's an int defaulting to `int(os.getenv("PULLER_MARKETS", "10"))`.
3. **Rotate in the `Collector`.** After each `refresh_status()`, which runs every `REFRESH_SECONDS` and on the first cycle, count the markets with `status == "active"`. If there are fewer than the target:
   - Call `find_markets` for the missing number, excluding every `market_id` already in the registry (any status). When the registry's `discovery.max_per_event` is 1, also exclude the `event_id` of every market in the registry (any status), so a replacement never comes from an event we've already sampled.
   - Append the new entries to `registry["markets"]`, with `"status": "active"` and `"added_at": utc_iso()`.
   - Start their trade cursor at now minus the interval, the same as at startup.
   - Save the registry atomically (`save_registry`), and log `rotation: added <n> market(s): <ids>`.
   - Log a WARNING and carry on if discovery fails or finds fewer than needed.
4. **Stop emitting records for stopped markets.** Books and trades are already requested only for active markets (`collect_snapshots` and `collect_trades`). What changes:
   - `collect_snapshots` no longer writes an invalid "market not trading" record for stopped markets.
   - `refresh_status` checks only markets that are `active`, so the Gamma calls don't grow with every rotation. A stopped market stays stopped.
   - Stopped markets stay in the registry, so their history and MySQL rows stay.
   - Write this down in the spec's "Implementation notes", because it changes the earlier "stopped markets stay in the files, marked invalid" behaviour.
   - The loader republishes the registry when the file changes, so MySQL `markets` picks up new markets and the `stopped` status by itself.
5. **Compose:** change the `puller` command to `collect --interval 30 --outdir data --target-active $${PULLER_MARKETS}`. Move `PULLER_MARKETS: ${PULLER_MARKETS:-10}` into the shared `x-python.environment` block and delete the puller's own `environment:`. Today that block wipes the puller's shared settings (CONTRACTS §1 "Environment"). Check with `docker compose config puller | grep -E 'PULLER_MARKETS|DATA_DIR'`.
6. **Tests:** `scripts/tests/test_market_rotation.py` (pytest).
   - Monkeypatch `request_json` to serve a small fixture: 3 events with tradeable markets, and the Gamma `/markets/<id>` responses.
   - Test that:
     - (a) with 2 of 4 registry markets stopped and a target of 4, rotation adds exactly 2 new markets, never a market already in the registry, and (with `max_per_event` 1) never an event already in the registry
     - (b) with nothing stopped, nothing is added and no discovery call is made
     - (c) a discovery error leaves the registry unchanged
     - (d) `cmd_discover` still selects the same markets from the same fixture

### Acceptance

```
docker compose run --rm --no-deps --entrypoint python puller -m pytest -q -p no:cacheprovider scripts/tests    # all pass
docker compose up -d puller && sleep 90
docker compose logs --since 90s puller | grep -E "rotation: added|status changed"           # rotation happened (markets are dead today)
python3 -c "import json;m=json.load(open('data/metadata/markets.json'))['markets'];print(sum(x['status']=='active' for x in m))"   # 10
sleep 60; docker compose logs --since 60s puller | grep -E "cycle [0-9]+: [0-9]+/[0-9]+ snapshots valid" | tail -1   # 10/10 (or close; quiet books may be invalid)
docker compose exec mysql sh -c 'mysql -uapp -p"$MYSQL_PASSWORD" polymarket -e "SELECT status, COUNT(*) FROM markets GROUP BY status"'   # active 10, stopped >= 7
```

**Done when** the tests pass, the live registry is back to 10 active markets, and the PR is open.

---

## S3 (wave 2): Scheduled Spark scoring

**Branch:** `Phase2SlavaS3`. **PR title:** `infra: scheduled Spark scoring (S3)`.
**Precondition:** `spark-jobs/submit.sh` is on `origin/main` (R1 merged).

### Steps

1. **`scripts/schedule_scorer.sh`** (bash, executable):
   - Sleep `SCHEDULER_INITIAL_DELAY_SECONDS` (default 120). Then loop forever:
     - Record the start time and run `spark-jobs/submit.sh --hours "${SCORER_HOURS:-24}"`.
     - Map its exit code: 0 is `succeeded`, 2 is `nothing-to-score`, 75 is `skipped`, anything else is `failed`.
     - Log one line: `scheduler: run finished status=<status> exit=<code> duration=<s>s next_in=<s>s`.
     - Sleep until the next slot: `SCORER_INTERVAL_MINUTES` minus the duration, and never less than 0.
   - Handle SIGTERM: run both `sleep` **and** `submit.sh` in the background and `wait` on them, with `trap 'kill $child 2>/dev/null; exit 0' TERM`. Bash runs the trap only once a foreground child exits, so the backgrounding is what makes `docker compose stop` take under 5 s, even mid-run.
   - A failed run never ends the loop.
2. **`scheduler` service** in the root `docker-compose.yml`:
   - `<<: *spark` (R1's anchor; CONTRACTS §1 "Environment"), with **no** service-level `environment:`.
   - **No** `profiles` key, so it's part of the default stack.
   - `container_name: polymarket-scheduler`, `entrypoint: ["scripts/schedule_scorer.sh"]`, `restart: unless-stopped`, `mem_limit: 1500m`
   - add `SCORER_INTERVAL_MINUTES`, `SCHEDULER_INITIAL_DELAY_SECONDS` and `SCORER_HOURS` as `${VAR:-default}` lines in the `x-spark.environment` block
   - `depends_on` `cassandra-init` and `mysql-migrate` (completed) and `mysql` (healthy)
3. Add `SCORER_INTERVAL_MINUTES=15`, `SCHEDULER_INITIAL_DELAY_SECONDS=120` and `SCORER_HOURS=24` to `.env.example`.
4. Add a "Scheduled runs" section to `spark-jobs/README.md`: one paragraph and the log line format, plus how to change the interval and how to pause the scheduler (`docker compose stop scheduler`). That README is Roshit's file; this one section is allowed.

### Acceptance

```
SCORER_INTERVAL_MINUTES=3 SCHEDULER_INITIAL_DELAY_SECONDS=10 docker compose up -d scheduler
sleep 420; docker compose logs scheduler | grep "scheduler: run finished"         # 2 or more lines; status=succeeded (or nothing-to-score if Cassandra is empty)
docker compose exec mysql sh -c 'mysql -uapp -p"$MYSQL_PASSWORD" polymarket -e "SELECT started_at,status,engine FROM model_runs ORDER BY started_at DESC LIMIT 3"'   # new rows about 3 min apart
docker compose run --rm spark-scorer --dry-run; echo "exit=$?"                    # exit=75 if it overlaps a scheduled run, else 0. Run it during a run to show the lock
time docker compose stop scheduler                                                # real < 5s
docker compose up -d scheduler                                                    # back to the defaults from .env (15 min)
docker stats --no-stream --format "{{.Name}} {{.MemUsage}}" | grep scheduler      # under 1.5 GiB during a run
```

**Done when** the scheduler runs on its own in the default stack, overlapping runs are skipped and never doubled, and the PR is open.

---

## S4 (wave 2): Archive processed puller files to HDFS

**Branch:** `Phase2SlavaS4`. **PR title:** `ingestion: archive processed puller files to HDFS (S4)`.
**Precondition:** `docker/hadoop/compose.hadoop.yml` is on `origin/main` (A2 merged), and the `hadoop` profile runs on your machine. Use lean mode on a 7 GB VM; see CONTRACTS §8.

### Steps

1. **`ingestion/archive_hdfs.py`** (Python 3.11, `requests` only, which the image already has):
   - Arguments: `--data` (default `$DATA_DIR`), `--once`, and `--interval` (default `$HDFS_ARCHIVE_INTERVAL_SECONDS` or 300).
   - Each pass:
     - List `data/outbox/processed/*.jsonl` and group the files by UTC date of their mtime, giving `dt=YYYY-MM-DD`.
     - For each date, call WebHDFS `LISTSTATUS` on `/polymarket/raw/dt=<date>`; a 404 means it's empty, so `MKDIRS` it.
     - Upload each file that isn't listed yet with the two-step `CREATE`: a PUT to `WEBHDFS_URL/webhdfs/v1/<path>?op=CREATE&overwrite=false&user.name=$HDFS_USER` with `allow_redirects=False`, then a PUT of the file body to the `Location` header (the DataNode).
     - Log `archive: uploaded <n> file(s), <bytes> bytes; <m> already archived`.
   - Never delete or move local files.
   - On a connection error, log it and try again next pass; the process doesn't exit.
2. **`hdfs-archiver` service** in the root `docker-compose.yml`, at the end of `services:`:
   - `<<: *python`, `profiles: ["hadoop"]`, `container_name: polymarket-hdfs-archiver`
   - `command: ["python", "ingestion/archive_hdfs.py"]`
   - no service-level `environment:`: add `WEBHDFS_URL` (skip it if K2 or A2 already added it), `HDFS_USER` and `HDFS_ARCHIVE_INTERVAL_SECONDS` as `${VAR:-default}` lines in the shared `x-python.environment` block (CONTRACTS §1 "Environment")
   - `mem_limit: 256m`, `restart: unless-stopped`
   - `depends_on: hdfs-init: condition: service_completed_successfully`
3. Add `HDFS_USER=root` and `HDFS_ARCHIVE_INTERVAL_SECONDS=300` to `.env.example`.
4. Update `ingestion/README.md` with an "HDFS archive" section: what's archived, where (CONTRACTS §4), and how to verify it.

### Acceptance

```
docker compose --profile hadoop up -d hdfs-archiver && sleep 120
docker compose logs hdfs-archiver | grep "archive: uploaded" | tail -2           # the first pass uploads many; later passes upload only new files
ls data/outbox/processed/*.jsonl | wc -l                                          # N
docker compose exec namenode hdfs dfs -count /polymarket/raw                      # FILE_COUNT == N (give or take files that arrived after the last pass)
docker compose exec namenode sh -c 'hdfs dfs -cat "/polymarket/raw/dt=*/trades_*.jsonl" | head -c 300'   # real JSON records
docker compose run --rm --no-deps --entrypoint python hdfs-archiver ingestion/archive_hdfs.py --once   # "uploaded 0 file(s)" when nothing is new: idempotent
docker compose stop namenode; sleep 330; docker compose ps hdfs-archiver          # still Up; the log shows a connection error, not a crash
docker compose start namenode
```

**Done when** HDFS holds every processed file, re-runs upload nothing twice, and the PR is open.

---

## S5 (wave 3): Project debrief (½ page)

**Branch:** `Phase2SlavaS5`. **PR title:** `docs: project debrief (S5)`.
**Precondition:** `Assignments/phase-02/deliverables/business-requirements-final.docx` is on `origin/main`. Heads-up: R3 has a page-length risk (README "Known risks"), so this may land late; draft from the sources early. That means the build is finished, so the debrief can be honest about all of it.

### Steps

1. Gather the facts:
   - all 4 logs in `Assignments/phase-02/reports/`
   - `STATUS.md` (Decisions and Log)
   - `git log --since=2026-09-01 --no-merges --format='%ad %an %s' --date=short`
   - [`Assignments/phase-01.md`](../phase-01.md)
2. Write `Assignments/phase-02/deliverables/debrief.md`: **at most 300 words**, with the brief's 3 headings.
   - **What went well:** for example, the file-based puller that allowed replay, one Python image, and the stack-ordered PRs on Oct 28.
   - **What could have gone better:** for example, the Phase 1 integration crunch, VM memory limits, dead markets, late Spark.
   - **If we started over, what we'd do differently:** for example scope, technology and topic. Cover at least 1 concrete change in each of those 3 categories.
   - Use only facts that appear in the sources. No blame, and name components rather than people.
3. Export `debrief.docx` with python-docx, run in a container instead of a venv (the host's Python 3.14 has no `venv`/`ensurepip`): `docker compose run --rm --no-deps --entrypoint sh puller -c "pip install --user -q python-docx && python <your-script>.py"` (HOME is `/tmp` there, so `--user` works). Keep it at half a page.
4. Add a `Human check:` line to your report asking each teammate to read the debrief and confirm it before Dec 2.

**Done when** `debrief.md` and `debrief.docx` are committed, the .md is ≤ 300 words (`wc -w`), and the PR is open.
