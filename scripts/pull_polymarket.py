#!/usr/bin/env python3
"""Collect Polymarket order-book snapshots and trades into completed JSONL files.

Spec: docs/polymarket-data-puller-spec.md (see its implementation notes for
where this script goes beyond the spec).

    python scripts/pull_polymarket.py discover --limit 10 --outdir data
    python scripts/pull_polymarket.py collect --interval 30 --cycles 3 --outdir data
    python scripts/pull_polymarket.py backfill --hours 24 --outdir data

`discover` saves a fixed market registry to <outdir>/metadata/markets.json.
`collect` polls those markets and publishes, per cycle, to <outdir>/outbox/ready/:

    snapshots_<run_id>_<cycle>.jsonl   one YES-book snapshot per registry market
    trades_<run_id>_<cycle>.jsonl      trades new since the last cycle (if any)

`backfill` writes the registry markets' recent trade history to
trades_<run_id>_backfill.jsonl, in the same record format.

Files are written as *.jsonl.tmp and renamed only once complete, so a reader
that picks up *.jsonl never sees a partial file.
"""

import argparse
import email.utils
import hashlib
import json
import logging
import os
import sys
import time
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path

import requests

GAMMA_URL = "https://gamma-api.polymarket.com"
CLOB_URL = "https://clob.polymarket.com"
DATA_API_URL = "https://data-api.polymarket.com"

SCHEMA_VERSION = 1
TIMEOUT = (5, 15)  # (connect, read) seconds per request, not for the whole run
MAX_ATTEMPTS = 3
MAX_WAIT_SECONDS = 30
DISCOVERY_PAGE_SIZE = 100
DISCOVERY_MAX_PAGES = 50
BOOKS_BATCH_LIMIT = 500
REFRESH_SECONDS = 600
# Rotation skips markets that end sooner than this: the top of the 24h-volume list is mostly
# tonight's games and same-day price brackets, which stop within hours and have one-sided books.
ROTATION_MIN_HOURS_TO_END = 48
TRADES_PAGE_SIZE = 1000  # Data API v2 maximum; limit=1001 returns HTTP 400
TRADES_MAX_PAGES = 10  # stop paging after this many trades in one fetch (v1 capped offsets at 10,000)
TRADES_LOOKBACK_SECONDS = 60  # re-scan this far behind each cursor in case a trade is indexed late
# Public profile fields the Data API attaches to each trade. Features are
# per market, so these are dropped before storing the raw trade.
TRADE_PROFILE_FIELDS = frozenset({"name", "pseudonym", "bio", "profileImage", "profileImageOptimized",
                                  "profile_image", "profile_image_optimized"})
NO_YES_OUTCOME = "no single Yes outcome"

log = logging.getLogger("pull_polymarket")


class FetchError(Exception):
    """A request failed for good; str(exc) is the short reason stored in records."""


# --- HTTP -------------------------------------------------------------------

def new_session():
    session = requests.Session()
    session.headers.update({"User-Agent": "cis641-polymarket-puller/1.0", "Accept": "application/json"})
    return session


def request_json(session, method, url, *, params=None, body=None, parse_float=None):
    """Return decoded JSON, retrying connection errors, 429 and 5xx at most MAX_ATTEMPTS times."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            resp = session.request(method, url, params=params, json=body, timeout=TIMEOUT)
        except (requests.ConnectionError, requests.Timeout) as exc:
            reason = "timeout" if isinstance(exc, requests.Timeout) else "connection error"
            wait = backoff_seconds(attempt)
        else:
            if resp.status_code == 429 or resp.status_code >= 500:
                reason = f"HTTP {resp.status_code}"
                wait = retry_after_seconds(resp) or backoff_seconds(attempt)
            elif resp.status_code >= 400:
                raise FetchError(f"HTTP {resp.status_code}")
            else:
                try:
                    return resp.json(parse_float=parse_float) if parse_float else resp.json()
                except ValueError:
                    raise FetchError("invalid JSON") from None
        if attempt < MAX_ATTEMPTS:
            log.warning("%s %s: %s (attempt %d/%d), retrying in %.1fs",
                        method, url, reason, attempt, MAX_ATTEMPTS, wait)
            time.sleep(wait)
    raise FetchError(f"{reason} after {MAX_ATTEMPTS} attempts")


def backoff_seconds(attempt):
    return min(2 ** (attempt - 1), MAX_WAIT_SECONDS)


def retry_after_seconds(resp):
    value = resp.headers.get("Retry-After")
    if not value:
        return None
    try:
        seconds = float(value)
    except ValueError:
        try:
            seconds = (email.utils.parsedate_to_datetime(value) - datetime.now(UTC)).total_seconds()
        except (TypeError, ValueError):
            return None
    return min(max(seconds, 0.0), MAX_WAIT_SECONDS)


# --- Parsing helpers ----------------------------------------------------------

def utc_iso(dt=None):
    return (dt or datetime.now(UTC)).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_string_list(value):
    """Gamma encodes outcomes and token IDs as JSON strings; keep each item as an exact string."""
    if isinstance(value, str):
        try:
            value = json.loads(value, parse_int=str)
        except ValueError:
            return None
    if not isinstance(value, list):
        return None
    return [str(v) if isinstance(v, (str, int)) and not isinstance(v, bool) else None for v in value]


def parse_decimal(value):
    if isinstance(value, int) and not isinstance(value, bool):
        value = str(value)
    if not isinstance(value, str):
        return None
    try:
        number = Decimal(value)
    except InvalidOperation:
        return None
    return number if number.is_finite() else None


def decimal_str(number):
    return format(number.normalize(), "f")


# --- Files ------------------------------------------------------------------

def publish_atomically(path, write):
    """Write via a sibling .tmp file and rename, so readers never see a partial file."""
    tmp = path.with_name(path.name + ".tmp")
    try:
        with open(tmp, "w", encoding="utf-8", newline="\n") as fh:
            write(fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def publish_jsonl(path, records):
    def write(fh):
        for record in records:
            fh.write(json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n")
    publish_atomically(path, write)


def save_registry(path, registry):
    def write(fh):
        json.dump(registry, fh, ensure_ascii=False, indent=2)
        fh.write("\n")
    path.parent.mkdir(parents=True, exist_ok=True)
    publish_atomically(path, write)


def load_registry(path):
    try:
        registry = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        log.error("no registry at %s; run discover first", path)
        return None
    except ValueError as exc:
        log.error("registry %s is not valid JSON: %s", path, exc)
        return None
    markets = registry.get("markets") if isinstance(registry, dict) else None
    required = ("market_id", "condition_id", "asset_id", "outcome", "status")
    if not markets or not all(
        isinstance(m, dict) and all(isinstance(m.get(k), str) and m[k] for k in required) for m in markets
    ):
        log.error("registry %s has no usable markets; run discover again", path)
        return None
    return registry


# --- Discovery ----------------------------------------------------------------

def is_tradeable(market):
    return (market.get("active") is True and market.get("closed") is False
            and market.get("acceptingOrders") is True and market.get("enableOrderBook") is True)


def registry_entry(market, event):
    """Return (entry, None) for a usable market, or (None, reason) to skip it."""
    version = market.get("version")
    if version == "v1":
        token_ids = parse_string_list(market.get("clobTokenIds"))
    elif version == "v2":
        token_ids = parse_string_list(market.get("positionIds"))
    else:
        return None, f"unsupported version {version!r}"
    outcomes = parse_string_list(market.get("outcomes"))
    if not outcomes or not token_ids:
        return None, "missing outcomes or token IDs"
    if len(outcomes) != len(token_ids):
        return None, f"{len(outcomes)} outcomes but {len(token_ids)} token IDs"
    yes = [i for i, label in enumerate(outcomes) if label and label.strip().lower() == "yes"]
    if len(yes) != 1:
        return None, NO_YES_OUTCOME
    if not token_ids[yes[0]]:
        return None, "missing Yes token ID"
    if not market.get("conditionId"):
        return None, "missing conditionId"
    return {
        "market_id": str(market["id"]),
        "condition_id": market["conditionId"],
        "question": market.get("question"),
        "slug": market.get("slug"),
        "version": version,
        "outcome": outcomes[yes[0]],
        "asset_id": token_ids[yes[0]],
        "status": "active",
        "status_checked_at": utc_iso(),
        "end_date": market.get("endDate"),
        "event_id": str(event.get("id")),
        "event_title": event.get("title"),
        "tags": [t["label"] for t in event.get("tags") or [] if isinstance(t, dict) and t.get("label")],
        "description": market.get("description"),
    }, None


def ends_before(market, cutoff):
    """True if the market's endDate is known and earlier than `cutoff` (an aware datetime)."""
    try:
        end = datetime.fromisoformat(str(market.get("endDate")).replace("Z", "+00:00"))
    except ValueError:
        return False
    return end.tzinfo is not None and end < cutoff


def find_markets(session, limit, order, max_per_event, exclude_market_ids=(), exclude_event_ids=(),
                 ends_after=None):
    """Up to `limit` tradeable markets from Gamma's events, as registry entries.

    Markets in `exclude_market_ids`, every market of an event in `exclude_event_ids`, and
    (if `ends_after` is given) markets whose endDate is before it are passed over.
    Raises FetchError if Gamma fails or answers unexpectedly.
    """
    params = {"closed": "false", "limit": DISCOVERY_PAGE_SIZE}
    if order != "none":
        params.update(order=order, ascending="false")
    exclude_market_ids = {str(m) for m in exclude_market_ids}
    exclude_event_ids = {str(e) for e in exclude_event_ids}
    selected, seen_ids, per_event, no_yes = [], set(), {}, 0
    cursor = None
    for _ in range(DISCOVERY_MAX_PAGES):
        page = request_json(session, "GET", f"{GAMMA_URL}/events/keyset",
                            params={**params, "after_cursor": cursor} if cursor else params)
        events = page.get("events") if isinstance(page, dict) else None
        if not isinstance(events, list):
            raise FetchError("unexpected events/keyset response")
        for event in events:
            event_id = str(event.get("id"))
            if event_id in exclude_event_ids:
                continue
            for market in event.get("markets") or []:
                market_id = str(market.get("id"))
                if market_id in seen_ids or market_id in exclude_market_ids:
                    continue
                seen_ids.add(market_id)
                if not is_tradeable(market):
                    continue
                if ends_after is not None and ends_before(market, ends_after):
                    continue
                if max_per_event and per_event.get(event_id, 0) >= max_per_event:
                    continue
                entry, reason = registry_entry(market, event)
                if reason == NO_YES_OUTCOME:  # e.g. Up/Down markets; common, so only counted
                    no_yes += 1
                    continue
                if entry is None:
                    log.info("skipping market %s: %s", market_id, reason)
                    continue
                selected.append(entry)
                per_event[event_id] = per_event.get(event_id, 0) + 1
                if len(selected) >= limit:
                    break
            if len(selected) >= limit:
                break
        cursor = page.get("next_cursor")
        if len(selected) >= limit or not cursor or not events:
            break
    if no_yes:
        log.info("skipped %d markets with no single Yes outcome", no_yes)
    return selected


def cmd_discover(args):
    with new_session() as session:
        selected = find_markets(session, args.limit, args.order, args.max_per_event)
    if not selected:
        log.error("discover found no usable markets")
        return 1
    if len(selected) < args.limit:
        log.warning("discover found only %d of %d requested markets", len(selected), args.limit)
    path = args.outdir / "metadata" / "markets.json"
    save_registry(path, {
        "schema_version": SCHEMA_VERSION,
        "created_at": utc_iso(),
        "discovery": {"order": args.order, "max_per_event": args.max_per_event},
        "markets": selected,
    })
    for m in selected:
        log.info("selected %s  %s", m["market_id"], m["question"])
    log.info("saved %d markets to %s", len(selected), path)
    return 0


# --- Snapshot records ---------------------------------------------------------

def best_level(levels, pick):
    """Return (price, source string) of the best level, or None for an empty side."""
    if not isinstance(levels, list):
        raise ValueError("malformed book")
    prices = []
    for level in levels:
        if not isinstance(level, dict):
            raise ValueError("malformed book")
        price, size = parse_decimal(level.get("price")), parse_decimal(level.get("size"))
        if price is None or size is None or not 0 < price < 1 or size <= 0:
            raise ValueError("invalid numeric value")
        prices.append((price, level["price"]))
    return pick(prices, key=lambda p: p[0]) if prices else None


def quote_fields(book, market):
    """Validate one CLOB book and derive its quote. Never substitutes a price."""
    fields = {"source_timestamp_ms": None, "valid": False}
    timestamp = book.get("timestamp")
    if isinstance(timestamp, (str, int)) and str(timestamp).isdigit():
        fields["source_timestamp_ms"] = str(timestamp)
    if book.get("market") not in (None, market["condition_id"]):
        return {**fields, "error": "book is for a different market"}
    try:
        bid = best_level(book.get("bids"), max)
        ask = best_level(book.get("asks"), min)
    except ValueError as exc:
        return {**fields, "error": str(exc)}
    fields["best_bid"] = bid[1] if bid else None
    fields["best_ask"] = ask[1] if ask else None
    missing = [side for side, level in (("bid", bid), ("ask", ask)) if level is None]
    if missing:
        return {**fields, "error": f"missing {' and '.join(missing)} side"}
    if bid[0] > ask[0]:
        return {**fields, "error": "crossed quotes"}
    return {**fields, "midpoint": decimal_str((bid[0] + ask[0]) / 2),
            "spread": decimal_str(ask[0] - bid[0]), "valid": True, "error": None}


def snapshot_record(market, batch_id, collected_at, book, request_error):
    record = {
        "schema_version": SCHEMA_VERSION,
        "record_id": f"{batch_id}:{market['asset_id']}",
        "batch_id": batch_id,
        "market_id": market["market_id"],
        "condition_id": market["condition_id"],
        "asset_id": market["asset_id"],
        "outcome": market["outcome"],
        "collected_at": collected_at,
        "source_timestamp_ms": None,
        "best_bid": None,
        "best_ask": None,
        "midpoint": None,
        "spread": None,
        "valid": False,
        "error": None,
        "raw_book": book,
    }
    if market["status"] != "active":
        record["error"] = "market not trading"
    elif request_error:
        record["error"] = request_error
    elif book is None:
        record["error"] = "no book returned"
    else:
        record.update(quote_fields(book, market))
    return record


# --- Trade records ------------------------------------------------------------

def fetch_trades(session, condition_ids, oldest):
    """Return raw trades for these markets, newest first, paging back to `oldest` (epoch seconds)."""
    raw, cursor = [], None
    for _ in range(TRADES_MAX_PAGES):
        params = {"condition_id": ",".join(condition_ids), "limit": TRADES_PAGE_SIZE}
        if cursor:
            params["cursor"] = cursor
        # parse_float=str keeps prices and sizes as the API's exact decimal text.
        body = request_json(session, "GET", f"{DATA_API_URL}/v2/trades", parse_float=str, params=params)
        page = body.get("data") if isinstance(body, dict) else None
        pagination = body.get("pagination") if isinstance(body, dict) else None
        if not isinstance(page, list) or not isinstance(pagination, dict):
            raise FetchError("unexpected trades response")
        raw.extend(page)
        last = page[-1] if page else None
        cursor = pagination.get("next_cursor")
        if (not pagination.get("has_more") or not cursor or not isinstance(last, dict)
                or not isinstance(last.get("timestamp"), int) or last["timestamp"] < oldest):
            return raw
    log.warning("over %d trades since %s; older ones were not fetched",
                TRADES_MAX_PAGES * TRADES_PAGE_SIZE, utc_iso(datetime.fromtimestamp(oldest, UTC)))
    return raw


def trade_record(trade, market, batch_id, collected_at):
    # Data API v2 field names; same identity fields in the same order as v1
    # (transactionHash, asset, ..., proxyWallet), so a trade keeps its v1 record_id.
    identity = "|".join(str(trade.get(k)) for k in
                        ("transaction_hash", "token_id", "side", "price", "size", "timestamp", "proxy_wallet"))
    price, size = parse_decimal(trade.get("price")), parse_decimal(trade.get("size"))
    timestamp = trade["timestamp"]
    if trade.get("side") not in ("BUY", "SELL"):
        error = "invalid side"
    elif price is None or size is None or not 0 < price < 1 or size <= 0:
        error = "invalid numeric value"
    elif not trade.get("token_id") or not trade.get("transaction_hash"):
        error = "missing trade identifiers"
    else:
        error = None
    return {
        "schema_version": SCHEMA_VERSION,
        "record_type": "trade",
        "record_id": "trade:" + hashlib.sha256(identity.encode()).hexdigest()[:32],
        "batch_id": batch_id,
        "market_id": market["market_id"],
        "condition_id": market["condition_id"],
        "asset_id": str(trade["token_id"]) if trade.get("token_id") else None,
        "outcome": trade.get("outcome"),
        "side": trade.get("side"),
        "price": decimal_str(price) if price is not None else None,
        "size": decimal_str(size) if size is not None else None,
        "proxy_wallet": trade.get("proxy_wallet"),
        "transaction_hash": trade.get("transaction_hash"),
        "traded_at": utc_iso(datetime.fromtimestamp(timestamp, UTC)),
        "source_timestamp_s": str(timestamp),
        "collected_at": collected_at,
        "valid": error is None,
        "error": error,
        "raw_trade": {k: v for k, v in trade.items() if k not in TRADE_PROFILE_FIELDS},
    }


# --- Collection -------------------------------------------------------------

class Collector:
    def __init__(self, session, registry, registry_path, outdir, interval, with_trades, target_active=None):
        self.session = session
        self.interval = interval
        self.target_active = target_active
        self.registry = registry
        self.markets = registry["markets"]
        self.registry_path = registry_path
        self.ready_dir = outdir / "outbox" / "ready"
        self.ready_dir.mkdir(parents=True, exist_ok=True)
        self.run_id = uuid.uuid4().hex
        self.cycle = 0
        self.last_refresh = None
        self.with_trades = with_trades
        # Trades are pulled newest-first and kept from TRADES_LOOKBACK_SECONDS
        # before each market's newest seen trade; seen_trades drops the repeats
        # that overlap creates.
        start = int(time.time() - interval)
        self.trade_since = {m["condition_id"]: start for m in self.markets}
        self.seen_trades = {}

    def run_cycle(self):
        self.cycle += 1
        batch_id = f"{self.run_id}:{self.cycle:06d}"
        if self.last_refresh is None or time.monotonic() - self.last_refresh >= REFRESH_SECONDS:
            self.refresh_status()
            self.rotate()

        snapshots = self.collect_snapshots(batch_id)
        publish_jsonl(self.ready_dir / f"snapshots_{self.run_id}_{self.cycle:06d}.jsonl", snapshots)
        summary = f"{sum(r['valid'] for r in snapshots)}/{len(snapshots)} snapshots valid"

        if self.with_trades:
            trades = self.collect_trades(batch_id)
            if trades:
                publish_jsonl(self.ready_dir / f"trades_{self.run_id}_{self.cycle:06d}.jsonl", trades)
            summary += "; trades request failed" if trades is None else f"; {len(trades)} new trades"

        for record in snapshots:
            if not record["valid"]:
                log.warning("cycle %d: market %s invalid: %s", self.cycle, record["market_id"], record["error"])
        log.info("cycle %d: %s", self.cycle, summary)

    def refresh_status(self):
        """Re-check each active market via Gamma. A stopped market stays stopped, and stays
        in the registry (its history and MySQL row remain), but gets no more records."""
        for market in self.markets:
            if market["status"] != "active":
                continue
            try:
                data = request_json(self.session, "GET", f"{GAMMA_URL}/markets/{market['market_id']}")
            except FetchError as exc:
                log.warning("status check for market %s failed: %s; keeping status %r",
                            market["market_id"], exc, market["status"])
                continue
            if not isinstance(data, dict):
                log.warning("status check for market %s returned an unexpected response", market["market_id"])
                continue
            status = "active" if is_tradeable(data) else "stopped"
            if status != market["status"]:
                log.warning("market %s status changed: %s -> %s", market["market_id"], market["status"], status)
            market["status"] = status
            market["status_checked_at"] = utc_iso()
        self.last_refresh = time.monotonic()
        save_registry(self.registry_path, self.registry)

    def rotate(self):
        """Top the registry back up to target_active active markets with newly discovered ones."""
        if not self.target_active:
            return
        missing = self.target_active - sum(m["status"] == "active" for m in self.markets)
        if missing <= 0:
            return
        discovery = self.registry.get("discovery") or {}
        max_per_event = discovery.get("max_per_event", 1)
        exclude_events = {m.get("event_id") for m in self.markets if m.get("event_id")} if max_per_event == 1 else ()
        try:
            found = find_markets(self.session, missing, discovery.get("order", "volume24hr"), max_per_event,
                                 exclude_market_ids={m["market_id"] for m in self.markets},
                                 exclude_event_ids=exclude_events,
                                 ends_after=datetime.now(UTC) + timedelta(hours=ROTATION_MIN_HOURS_TO_END))
        except FetchError as exc:
            log.warning("rotation: discovery failed: %s; %d active of %d target, will retry at the next refresh",
                        exc, self.target_active - missing, self.target_active)
            return
        if len(found) < missing:
            log.warning("rotation: found only %d of %d markets needed", len(found), missing)
        if not found:
            return
        start = int(time.time() - self.interval)
        for entry in found:
            entry["status"] = "active"
            entry["added_at"] = utc_iso()
            self.trade_since.setdefault(entry["condition_id"], start)
        self.markets.extend(found)
        save_registry(self.registry_path, self.registry)
        log.info("rotation: added %d market(s): %s", len(found), ", ".join(m["market_id"] for m in found))

    def collect_snapshots(self, batch_id):
        active = [m for m in self.markets if m["status"] == "active"]
        books, error = {}, None
        if active:
            try:
                books = self.fetch_books([m["asset_id"] for m in active])
            except FetchError as exc:
                error = str(exc)
        collected_at = utc_iso()
        return [snapshot_record(m, batch_id, collected_at, books.get(m["asset_id"]), error)
                for m in active]

    def fetch_books(self, asset_ids):
        books = {}
        for start in range(0, len(asset_ids), BOOKS_BATCH_LIMIT):
            body = [{"token_id": asset_id} for asset_id in asset_ids[start:start + BOOKS_BATCH_LIMIT]]
            data = request_json(self.session, "POST", f"{CLOB_URL}/books", body=body)
            if not isinstance(data, list):
                raise FetchError("unexpected books response")
            for book in data:
                if isinstance(book, dict) and book.get("asset_id") is not None:
                    books[str(book["asset_id"])] = book
        return books

    def collect_trades(self, batch_id):
        """Return trade records new since the last cycle, or None if the request failed."""
        active = {m["condition_id"]: m for m in self.markets if m["status"] == "active"}
        if not active:
            return []
        cutoff = {c: self.trade_since[c] - TRADES_LOOKBACK_SECONDS for c in active}
        try:
            raw = fetch_trades(self.session, list(active), min(cutoff.values()))
        except FetchError as exc:
            log.error("cycle %d: trades request failed: %s; will catch up next cycle", self.cycle, exc)
            return None

        collected_at = utc_iso()
        since = dict(self.trade_since)
        records = []
        for trade in raw:
            market = active.get(trade.get("condition_id")) if isinstance(trade, dict) else None
            timestamp = trade.get("timestamp") if market else None
            if not isinstance(timestamp, int) or timestamp < cutoff[market["condition_id"]]:
                continue
            record = trade_record(trade, market, batch_id, collected_at)
            if record["record_id"] in self.seen_trades:
                continue
            self.seen_trades[record["record_id"]] = timestamp
            since[market["condition_id"]] = max(since[market["condition_id"]], timestamp)
            records.append(record)
        self.trade_since = since
        floor = min(since[c] for c in active) - TRADES_LOOKBACK_SECONDS  # stopped markets' cursors no longer move
        self.seen_trades = {rid: ts for rid, ts in self.seen_trades.items() if ts >= floor}
        records.sort(key=lambda r: (r["source_timestamp_s"].zfill(12), r["record_id"]))
        return records


def cmd_backfill(args):
    """Fetch the last --hours of trades for every registry market into one trades_<run>_backfill.jsonl."""
    registry = load_registry(args.outdir / "metadata" / "markets.json")
    if registry is None:
        return 1
    run_id = uuid.uuid4().hex
    batch_id = f"{run_id}:backfill"
    oldest = int(time.time() - args.hours * 3600)
    records, seen = [], set()
    with new_session() as session:
        for market in registry["markets"]:
            try:
                raw = fetch_trades(session, [market["condition_id"]], oldest)
            except FetchError as exc:
                log.error("market %s: backfill failed: %s", market["market_id"], exc)
                continue
            collected_at = utc_iso()
            count = 0
            for trade in raw:
                timestamp = trade.get("timestamp") if isinstance(trade, dict) else None
                if not isinstance(timestamp, int) or timestamp < oldest:
                    continue
                record = trade_record(trade, market, batch_id, collected_at)
                if record["record_id"] not in seen:
                    seen.add(record["record_id"])
                    records.append(record)
                    count += 1
            log.info("market %s: %d trades in the last %gh", market["market_id"], count, args.hours)
    records.sort(key=lambda r: (r["source_timestamp_s"].zfill(12), r["record_id"]))
    ready_dir = args.outdir / "outbox" / "ready"
    ready_dir.mkdir(parents=True, exist_ok=True)
    path = ready_dir / f"trades_{run_id}_backfill.jsonl"
    publish_jsonl(path, records)
    log.info("backfill %s: %d trades -> %s", run_id, len(records), path)
    return 0


def cmd_collect(args):
    registry_path = args.outdir / "metadata" / "markets.json"
    registry = load_registry(registry_path)
    if registry is None:
        return 1
    with new_session() as session:
        collector = Collector(session, registry, registry_path, args.outdir, args.interval, not args.no_trades,
                              args.target_active)
        log.info("run %s: %d markets every %ss, %s cycles%s", collector.run_id, len(collector.markets),
                 args.interval, args.cycles or "unlimited", "" if collector.with_trades else ", no trades")
        next_slot = time.monotonic()
        try:
            while True:
                collector.run_cycle()
                if args.cycles is not None and collector.cycle >= args.cycles:
                    break
                next_slot += args.interval
                now = time.monotonic()
                if now > next_slot:
                    skipped = int((now - next_slot) // args.interval) + 1
                    next_slot += skipped * args.interval
                    log.warning("cycle %d overran the %ss interval; skipped %d slot(s)",
                                collector.cycle, args.interval, skipped)
                time.sleep(max(next_slot - now, 0))
        except KeyboardInterrupt:
            log.info("run %s interrupted after %d completed cycle(s)", collector.run_id, collector.cycle)
            return 130
    log.info("run %s finished: %d cycle(s)", collector.run_id, collector.cycle)
    return 0


# --- CLI ----------------------------------------------------------------------

def positive_int(text):
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def positive_float(text):
    value = float(text)
    if not value > 0:
        raise argparse.ArgumentTypeError("must be greater than 0")
    return value


def non_negative_int(text):
    value = int(text)
    if value < 0:
        raise argparse.ArgumentTypeError("must be 0 or more")
    return value


def parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)

    discover = sub.add_parser("discover", help="select a fixed set of markets and save the registry")
    discover.add_argument("--limit", type=positive_int, default=10, help="markets to select (default 10)")
    discover.add_argument("--outdir", type=Path, default=Path("data"))
    discover.add_argument("--order", default="volume24hr", choices=["volume24hr", "none"],
                          help="sort events by 24h volume (default) or keep Gamma's default order")
    discover.add_argument("--max-per-event", type=non_negative_int, default=1,
                          help="markets to take from one event (default 1; 0 = no cap)")
    discover.set_defaults(func=cmd_discover)

    collect = sub.add_parser("collect", help="poll the registry markets and publish JSONL files")
    collect.add_argument("--interval", type=positive_float, default=30.0, help="seconds between cycles")
    collect.add_argument("--cycles", type=positive_int, help="stop after N cycles (default: run until Ctrl+C)")
    collect.add_argument("--outdir", type=Path, default=Path("data"))
    collect.add_argument("--no-trades", action="store_true", help="collect book snapshots only")
    collect.add_argument("--target-active", type=non_negative_int, default=int(os.getenv("PULLER_MARKETS", "10")),
                         help="replace stopped markets to keep this many active (default $PULLER_MARKETS or 10;"
                              " 0 = never replace)")
    collect.set_defaults(func=cmd_collect)

    backfill = sub.add_parser("backfill", help="fetch recent trade history for the registry markets")
    backfill.add_argument("--hours", type=positive_float, default=24.0, help="how far back to fetch (default 24)")
    backfill.add_argument("--outdir", type=Path, default=Path("data"))
    backfill.set_defaults(func=cmd_backfill)
    return parser.parse_args(argv)


def setup_logging(outdir):
    log_dir = outdir / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    formatter = logging.Formatter("%(asctime)s.%(msecs)03dZ %(levelname)s %(message)s", "%Y-%m-%dT%H:%M:%S")
    formatter.converter = time.gmtime
    for handler in (logging.FileHandler(log_dir / "collector.log", encoding="utf-8"), logging.StreamHandler()):
        handler.setFormatter(formatter)
        log.addHandler(handler)
    log.setLevel(logging.INFO)


def main(argv=None):
    args = parse_args(argv)
    setup_logging(args.outdir)
    try:
        return args.func(args)
    except FetchError as exc:
        log.error("%s failed: %s", args.command, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
