# Polymarket data puller specification

Build a small Python script that collects Polymarket price snapshots into completed JSONL files. A separate file loader will publish those records to Kafka for the anomaly detector. This file-first approach suits a class MVP because collection, replay, and infrastructure can be tested separately.

## Build scope and defaults

| Setting | MVP decision |
| --- | --- |
| Entry point | scripts/pull_polymarket.py |
| Collection | 10 fixed markets; YES outcome only; every 30 seconds |
| Output | One completed JSONL file per polling cycle |
| Dependencies | Python 3.11 or newer; requests; standard library |
| First milestone | API responses become valid files on the Mac |

The first implementation owns discovery, polling, validation, logging, and file creation. Kafka loading and anomaly scoring follow as separate steps. Store the full API book response with each normalized record so later features can be added without collecting again.

## Where to run each part

| Location | Run here |
| --- | --- |
| Mac | Edit the existing Git clone; run and debug the Python puller. |
| Ubuntu VM | Run Kafka, Cassandra, Hadoop, and the file loader for integration. |
| Final demonstration | Run the tested puller in the VM if one environment is easier to manage. |

Use the same script in both environments. Create a fresh Python virtual environment inside each; do not copy the Mac environment into Linux. Keep the Mac awake during collection; a VM also pauses when its host sleeps. Broker networking is needed only when the loader is introduced.

## Prepare the cloned repository

Run these commands in the repository root on your Mac. Confirm the current branch before editing.

```bash
git status --short
git branch --show-current
python3 -m venv .venv
source .venv/bin/activate
python -m pip install requests
python -m pip freeze > requirements.txt
```

Add .venv/, data/, and __pycache__/ to .gitignore. Commit the specification, script, and dependency file. Generated dumps stay outside Git. Keep only a tiny intentional sample under tests/fixtures/ if needed. [4]

## API collection contract

Use ordinary HTTPS requests. Public discovery and order-book reads require no trading credentials. The collector uses Gamma to establish a registry and CLOB to retrieve price snapshots. [1, 3]

### Discover a fixed set of markets

```text
GET https://gamma-api.polymarket.com/events/keyset
Parameters: closed=false, limit=100
Next page: after_cursor=<returned next_cursor>
```

Walk the nested markets, remove duplicate market IDs, and keep active markets with closed=false, acceptingOrders=true, and enableOrderBook=true. Stop when the requested limit is reached or pagination ends. Save the selected registry to data/metadata/markets.json. Keep market_id, condition_id, question, slug, version, YES asset_id, and current status. [1, 2]

Parse the JSON string in outcomes and identify the YES label by its array index. For version v1, parse clobTokenIds; for v2, use positionIds. Match labels and IDs at that index. Preserve IDs as strings. Skip unsupported versions, missing IDs, or inconsistent arrays with a logged reason. If no usable markets remain, exit with an error. [2]

A collect run uses that fixed registry. Refresh selected markets via Gamma every 10 minutes to check status; record a market that has stopped trading as invalid. Keep its ID in the cohort rather than silently replacing it.

### Poll the selected YES outcomes

```text
POST https://clob.polymarket.com/books
Content-Type: application/json
Body: [{"token_id": "<YES_ASSET_ID>"}, ...]
```

Send one batch per polling cycle. Match returned books by asset_id, not response position. A batch supports up to 500 items. Find the highest bid and lowest ask; do not assume book arrays are sorted. Midpoint is their average, and spread is ask minus bid. [3]

### Handle failures without fabricating prices

Use a requests.Session and an explicit timeout such as timeout=(5, 15). Allow at most three attempts for connection errors, rate limiting, or server errors, with bounded backoff and Retry-After handling where supplied. Do not retry permanent client errors indefinitely. Requests timeouts bound connection and read waiting, not the entire run. [5]

Emit one record per selected market per completed cycle. Missing books, missing quote sides, invalid numeric values, crossed quotes, closed markets, and exhausted retries produce valid=false, null derived prices, and a reason. Successful HTTP responses still require schema validation. Never substitute zero or the previous price.

Use a monotonic schedule, UTC collection timestamps, and an optional cycle limit. If a slow request overruns the interval, skip elapsed slots and log the gap instead of sending a burst of catch-up requests. Ctrl+C closes the session and leaves already published files intact.

## Dump format and file publication

Use UTF-8 JSONL: each line is one complete JSON object. Prices and sizes use decimal strings; the detector can convert them when calculating features. The following record is illustrative and its IDs and prices are sample values.

```json
{
  "schema_version": 1,
  "record_id": "demo01:000001:123456",
  "batch_id": "demo01:000001",
  "market_id": "market123",
  "condition_id": "0xexample",
  "asset_id": "123456",
  "outcome": "Yes",
  "collected_at": "2026-10-09T08:30:00.000Z",
  "source_timestamp_ms": "1791534600000",
  "best_bid": "0.61",
  "best_ask": "0.63",
  "midpoint": "0.62",
  "spread": "0.02",
  "valid": true,
  "error": null,
  "raw_book": {
    "asset_id": "123456",
    "bids": [
      {"price": "0.61", "size": "100"}
    ],
    "asks": [
      {"price": "0.63", "size": "120"}
    ]
  }
}
```

Generate a run UUID and cycle counter. A batch_id combines them; record_id adds the asset_id. Reuse these IDs during retries and replay. Keep source_timestamp_ms null when absent; collected_at is the collector receipt time, not a claim about when a trade occurred.

For an invalid record, set valid=false, use a short error string, and set midpoint and spread to null. Keep any available raw book; use raw_book=null when a request returns no usable book. Record invalid observations for auditing, and exclude them from scoring.

### Publish only completed files

Write snapshots_<run_id>_<cycle>.jsonl.tmp in data/outbox/ready/. Flush, optionally fsync, and close it. Then use os.replace to rename it to .jsonl in that same directory. The loader reads only .jsonl files. Same-filesystem renaming is essential to the atomic handoff. [6]

A crash can leave a .tmp file; the loader ignores it. Each completed file contains one record per registry market. Raw data remains available even when a record is invalid. Maintain an append-only data/logs/collector.log with cycle counts and failures.

## File loading and project milestones

The next program is scripts/load_dumps.py. Its job is to read completed dumps, validate each line, and publish records to polymarket.snapshots with market_id as the Kafka key. It reads files; it does not call Polymarket again.

Start with manual transfer of a few completed files to the VM. Later use a shared folder or SCP. Copy into a temporary filename on the receiving side and rename only after copying finishes. Run the loader beside Kafka so Mac-to-VM broker configuration can wait.

After Kafka acknowledges every record, mark the file processed and retain it for replay. If a file fails validation, leave it unprocessed and report its path. A crash after publication may cause redelivery: Kafka keys alone do not remove duplicates. The detector must ignore repeated record_id values when updating its baseline, and Cassandra writes must use deterministic row keys. For a restart, rebuild the short baseline from saved observations.

Archive processed dumps in HDFS in larger combined files, such as hourly JSONL batches. The detector consumes Kafka and writes observations and alerts to Cassandra. If the class requires a Hadoop compute job, run a batch Spark replay over the HDFS dump. The first milestone remains successful file collection.

### Proposed script interface

These commands define the interface to implement. Run them after writing the puller.

```bash
python scripts/pull_polymarket.py discover --limit 10 --outdir data
python scripts/pull_polymarket.py collect --interval 30 --cycles 3 --outdir data
```

For a longer collection, use --cycles 40 for roughly 20 minutes. Omitting --cycles runs until stopped. A later detector needs about 30 prior valid changes per market before scoring, and should reset its baseline after a collection gap.

### Acceptance checks

- Three cycles create three completed files with the selected-market count of parseable records in each.
- IDs remain strings; valid quotes match the source book; midpoint and spread calculations agree.
- A timeout or empty book produces an invalid record, without a fabricated price.
- An interrupted write never exposes a partial .jsonl file to the loader.
- Replaying the same file preserves record_id values and cannot update the detector baseline twice.

### Immediate work order

1. Save this spec under docs/ in your current branch. 2. Implement discovery and one polling cycle on the Mac. 3. Run the three-cycle smoke check. 4. Collect a longer dump. 5. Transfer a sample into the VM and connect the file loader to Kafka. 6. Add anomaly scoring and Cassandra output.

### Documentation

[1] [Polymarket Discover Markets](https://docs.polymarket.com/market-data/discover-markets)
[2] [Polymarket Market Details](https://docs.polymarket.com/market-data/market-details)
[3] [Polymarket Prices and Order Books](https://docs.polymarket.com/market-data/prices-order-books)
[4] [Python Virtual Environments](https://docs.python.org/3/library/venv.html)
[5] [Requests Timeouts and Errors](https://requests.readthedocs.io/en/latest/user/quickstart/)
[6] [Python os replace](https://docs.python.org/3/library/os.html#os.replace)

---

## Implementation notes (added 2026-10-09)

Where [`scripts/pull_polymarket.py`](../scripts/pull_polymarket.py) goes beyond or differs from the spec above, and why.

- **Discovery order.** `discover` asks Gamma for events sorted by 24-hour volume and takes at most one market per event. With Gamma's default order, five of the first ten usable markets had no trading in the previous 24 hours. Sorting by volume alone picked all ten from a single event. Running `--order none --max-per-event 0` reproduces the spec exactly.
- **Trades are collected too.** The team chose to collect both snapshots and trades. Each cycle also pulls new trades for the registry markets from `GET https://data-api.polymarket.com/trades` and publishes them to `trades_<run_id>_<cycle>.jsonl` next to the snapshot file. This keeps the trade-based features in the project plan possible: trade count, volume, unique wallets, and largest-trade share.
  - **Record format.** Trade records carry `"record_type": "trade"`. Their `record_id` is derived from the trade itself, so the same trade gets the same ID in every run.
  - **Raw data.** Each record keeps the raw trade, minus the public profile fields (`name`, `pseudonym`, `bio`, profile images). The features are per market, so those fields aren't needed.
  - **Empty cycles.** A cycle with no new trades writes no trades file.
  - **Failures.** A failed trades request is logged and picked up on the next cycle. Unlike book snapshots, trades are historical and can be backfilled. The limit is the Data API's offset cap of 10,000 trades.
- **Extra registry fields.** Each market also stores `end_date`, `event_id`, `event_title`, the event's `tags`, and `description`. The description is the market's rules text, which is the project's unstructured data. The tags settle the factual half of the open "category field" question: Gamma gives events tags but no single category.
- **Backfill.** `backfill --hours 24` writes the registry markets' recent trades to `trades_<run_id>_backfill.jsonl`, in the same record format. It gives the scorer a baseline without waiting a day. Readers must de-duplicate by `record_id`, because backfill and `collect` can overlap.
- **Status refresh.** The 10-minute check calls `GET https://gamma-api.polymarket.com/markets/{id}` for each market. Gamma's `/markets?id=…` list silently leaves out closed markets, so it can't report that a market stopped.
- **Loader routing (for `load_dumps.py`).** Route by file prefix: `snapshots_*` to `polymarket.snapshots`, and `trades_*` to the trades topic. The README calls the trades topic `polymarket-trades`.
- **API v2 (2026-11-30).** Polymarket retired Data API v1. Since 2026-11-05T00:40Z every `GET https://data-api.polymarket.com/trades` returns HTTP 410 with `{"error":"Data API v1 has been retired","migration":"https://data-api.polymarket.com/v2/"}` (first failure in `data/logs/collector.log`; also seen in GitHub Actions run 45101341014, PR #17). Trades now come from `GET https://data-api.polymarket.com/v2/trades`, and this note supersedes the endpoint and offset cap named under "Trades are collected too".
  - **Request.** `condition_id=<id>,<id>…` filters by market (`market` is rejected), `limit` is the page size (maximum 1000; `limit=1001` returns HTTP 400), and the next page is `cursor=<pagination.next_cursor>`. The response is `{"data": [...], "pagination": {"limit", "offset", "has_more", "next_cursor"}}`, newest first.
  - **Paging stops** when `has_more` is false or the last trade is older than the cursor window. Instead of v1's offset cap, a fetch reads at most `TRADES_MAX_PAGES` (10) pages of 1000, and logs the same "older ones were not fetched" warning past that.
  - **Field names** are snake_case: `proxyWallet` → `proxy_wallet`, `asset` → `token_id`, `conditionId` → `condition_id`, `transactionHash` → `transaction_hash`, `outcomeIndex` → `outcome_index`, `profileImage(Optimized)` → `profile_image(_optimized)`. The JSONL record format is unchanged. `record_id` hashes the same identity fields in the same order, so a trade keeps the id it had under v1 (checked in `scripts/tests/test_trades_v2.py` against a v1 record). `raw_trade` keeps the API's own v2 field names, still without the profile fields.
- **Market rotation (added 2026-11-30, Phase 2 S2).** This replaces the spec's "keep its ID in the cohort rather than silently replacing it" and the earlier "stopped markets stay in the files, marked invalid". Within a month, 7 of the 10 October markets had stopped trading, so a fixed cohort runs dry.
  - **Replacing.** After each status refresh, `collect --target-active N` (default `$PULLER_MARKETS`, 10) counts the `active` markets. If there are fewer than N, it runs the same discovery as `discover` for the missing number. That discovery skips every `market_id` already in the registry and, when the registry's `discovery.max_per_event` is 1, every event already in it, so a replacement never resamples an event. New entries are appended with `"status": "active"` and `"added_at"`, and their trades are collected from one interval back, like markets present at startup. The log says `rotation: added <n> market(s): <ids>`. A failed or short discovery is logged as a warning and retried at the next refresh. `--target-active 0` turns rotation off.
  - **Stopped markets.** They stay in the registry, so their history and MySQL `markets` rows stay, with `status` `stopped`. They get no more snapshot records (previously an invalid "market not trading" record every cycle) and no more status checks: once stopped, a market stays stopped. That keeps the number of Gamma calls per refresh at the number of active markets.
