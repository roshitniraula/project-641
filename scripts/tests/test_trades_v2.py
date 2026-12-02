"""Trades from Polymarket Data API v2 (S0).

Data API v1 (`GET /trades`) returns HTTP 410 since 2026-11-05. These tests serve
a canned v2 response through a monkeypatched `request_json` and check that the
puller follows the cursor, stops at `oldest`, and writes the same JSONL record
format (and the same `record_id`) as it did under v1.

Run: docker compose run --rm --no-deps --entrypoint python puller -m pytest -q -p no:cacheprovider scripts/tests
"""
import json
import logging
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pull_polymarket as pp  # noqa: E402

FIXTURES = Path(__file__).parent / "fixtures"
# One line from data/outbox/processed/trades_*.jsonl, written by the v1 puller on 2026-10-28.
V1_RECORD = json.loads((FIXTURES / "trade_v1_reference.json").read_text(encoding="utf-8"))

COND_A = "0x7586a96520578acaaaa4ea84a2582f197f84255da1f3392a7aa300386c187b37"
COND_B = "0x" + "b" * 64
MARKETS = {
    COND_A: {"market_id": "682705", "condition_id": COND_A, "asset_id": "1", "outcome": "Yes", "status": "active"},
    COND_B: {"market_id": "700001", "condition_id": COND_B, "asset_id": "2", "outcome": "Yes", "status": "active"},
}
V1_TO_V2 = {"proxyWallet": "proxy_wallet", "asset": "token_id", "conditionId": "condition_id",
            "transactionHash": "transaction_hash", "outcomeIndex": "outcome_index",
            "profileImage": "profile_image", "profileImageOptimized": "profile_image_optimized",
            "eventSlug": "event_slug"}


def v2_trade(timestamp, condition_id=COND_A, n=0, price="0.51", size="404.7"):
    """A trade as Data API v2 returns it (snake_case, profile fields included)."""
    return {
        "proxy_wallet": f"0x{n:040x}", "side": "BUY", "token_id": f"{1000 + n}",
        "condition_id": condition_id, "size": size, "price": price, "timestamp": timestamp,
        "title": "t", "slug": "s", "icon": "i", "event_slug": "e", "outcome": "Yes", "outcome_index": 0,
        "name": "someone", "pseudonym": "Pseudo-Nym", "bio": "bio", "profile_image": "img",
        "profile_image_optimized": "img2", "transaction_hash": f"0x{n:064x}",
    }


def as_api_text(trades, has_more, next_cursor):
    """Serialize like the API (numbers as JSON numbers) so parse_float=str is exercised."""
    data = [dict(t, price=float(t["price"]), size=float(t["size"])) for t in trades]
    return json.dumps({"data": data, "pagination": {"limit": pp.TRADES_PAGE_SIZE, "offset": 0,
                                                    "has_more": has_more, "next_cursor": next_cursor}})


class FakeDataApi:
    """Serves pages keyed by cursor (None = first page) and records every call."""

    def __init__(self, pages):
        self.pages = pages
        self.calls = []

    def __call__(self, session, method, url, *, params=None, body=None, parse_float=None):
        self.calls.append({"method": method, "url": url, "params": dict(params or {}), "parse_float": parse_float})
        text = self.pages[(params or {}).get("cursor")]
        return json.loads(text, parse_float=parse_float) if parse_float else json.loads(text)


@pytest.fixture
def two_pages(monkeypatch):
    # Page 1: newest trades, has_more. Page 2: reaches past `oldest` (1000) but still says has_more.
    # A third page exists only to prove the puller never asks for it.
    pages = {
        None: as_api_text([v2_trade(1300, n=1), v2_trade(1200, COND_B, n=2)], True, "c2"),
        "c2": as_api_text([v2_trade(1100, n=3), v2_trade(990, COND_B, n=4)], True, "c3"),
        "c3": as_api_text([v2_trade(900, n=5)], False, None),
    }
    api = FakeDataApi(pages)
    monkeypatch.setattr(pp, "request_json", api)
    return api


# (a) cursor paging --------------------------------------------------------------

def test_follows_cursor_and_stops_at_oldest(two_pages):
    raw = pp.fetch_trades(None, [COND_A, COND_B], oldest=1000)

    assert [t["timestamp"] for t in raw] == [1300, 1200, 1100, 990]
    assert len(two_pages.calls) == 2  # never requested "c3"
    first, second = (c["params"] for c in two_pages.calls)
    assert all(c["url"] == f"{pp.DATA_API_URL}/v2/trades" and c["method"] == "GET" for c in two_pages.calls)
    assert first == {"condition_id": f"{COND_A},{COND_B}", "limit": pp.TRADES_PAGE_SIZE}
    assert second == {**first, "cursor": "c2"}
    assert pp.TRADES_PAGE_SIZE <= 1000  # v2 rejects limit=1001 with HTTP 400
    assert all(c["parse_float"] is str for c in two_pages.calls)
    assert raw[0]["price"] == "0.51"  # exact decimal text, not a float


def test_stops_when_has_more_is_false(monkeypatch):
    api = FakeDataApi({None: as_api_text([v2_trade(1300)], False, "ignored")})
    monkeypatch.setattr(pp, "request_json", api)
    assert len(pp.fetch_trades(None, [COND_A], oldest=0)) == 1
    assert len(api.calls) == 1


def test_page_cap_logs_warning(monkeypatch, caplog):
    api = FakeDataApi({None: as_api_text([v2_trade(5000)], True, "next"),
                       "next": as_api_text([v2_trade(4000)], True, "next")})
    monkeypatch.setattr(pp, "request_json", api)
    monkeypatch.setattr(pp, "TRADES_MAX_PAGES", 3)
    with caplog.at_level(logging.WARNING, logger="pull_polymarket"):
        raw = pp.fetch_trades(None, [COND_A], oldest=0)
    assert len(api.calls) == 3 and len(raw) == 3
    assert "older ones were not fetched" in caplog.text


def test_unexpected_response_raises(monkeypatch):
    monkeypatch.setattr(pp, "request_json", FakeDataApi({None: json.dumps([v2_trade(1)])}))  # v1-style bare list
    with pytest.raises(pp.FetchError, match="unexpected trades response"):
        pp.fetch_trades(None, [COND_A], oldest=0)


# (b) record format unchanged ------------------------------------------------------

def test_record_keys_match_v1_record(two_pages):
    raw = pp.fetch_trades(None, [COND_A], oldest=1000)
    record = pp.trade_record(raw[0], MARKETS[COND_A], "run:000001", "2026-11-30T00:00:00.000Z")

    assert list(record) == list(V1_RECORD)  # same keys, same order
    assert record["valid"] is True and record["error"] is None
    assert record["asset_id"] == raw[0]["token_id"]
    assert record["proxy_wallet"] == raw[0]["proxy_wallet"]
    assert record["transaction_hash"] == raw[0]["transaction_hash"]
    assert record["condition_id"] == COND_A and record["market_id"] == "682705"
    assert record["price"] == "0.51" and record["size"] == "404.7"
    assert record["source_timestamp_s"] == "1300"
    assert not pp.TRADE_PROFILE_FIELDS & set(record["raw_trade"])  # profile data dropped
    assert "proxy_wallet" in record["raw_trade"]  # the rest of the v2 trade is kept


def test_missing_identifiers_marked_invalid():
    trade = v2_trade(1300)
    del trade["token_id"]
    record = pp.trade_record(trade, MARKETS[COND_A], "b", "c")
    assert record["valid"] is False and record["error"] == "missing trade identifiers"


# (c) record_id stable -------------------------------------------------------------

def test_record_id_stable_for_same_trade():
    trade = v2_trade(1300, n=7)
    first = pp.trade_record(dict(trade), MARKETS[COND_A], "run-1:000001", "2026-11-30T00:00:00.000Z")
    second = pp.trade_record(dict(trade), MARKETS[COND_A], "run-2:000009", "2026-11-30T01:00:00.000Z")
    assert first["record_id"] == second["record_id"]


def test_record_id_matches_v1_for_the_same_trade():
    # The v1 trade stored in raw_trade, renamed to v2 field names, hashes to the v1 record_id.
    v2 = {V1_TO_V2.get(k, k): v for k, v in V1_RECORD["raw_trade"].items()}
    record = pp.trade_record(v2, MARKETS[COND_A], V1_RECORD["batch_id"], V1_RECORD["collected_at"])
    assert record["record_id"] == V1_RECORD["record_id"]
    assert record == V1_RECORD | {"raw_trade": record["raw_trade"]}


# Callers ----------------------------------------------------------------------------

def registry():
    return {"discovery": {}, "markets": [dict(m) for m in MARKETS.values()]}


def test_collector_matches_trades_to_markets_by_condition_id(two_pages, tmp_path, monkeypatch):
    monkeypatch.setattr(pp.time, "time", lambda: 1000 + pp.TRADES_LOOKBACK_SECONDS + 30)
    collector = pp.Collector(None, registry(), tmp_path / "markets.json", tmp_path, 30, True)
    records = collector.collect_trades("run:000001")
    # cutoff is 1000: trades at 1300, 1200 and 1100 are new; 990 is older.
    assert sorted(r["source_timestamp_s"] for r in records) == ["1100", "1200", "1300"]
    assert {r["market_id"] for r in records} == {"682705", "700001"}
    assert collector.collect_trades("run:000002") == []  # seen trades aren't repeated


def test_backfill_writes_v2_trades(monkeypatch, tmp_path, caplog):
    (tmp_path / "metadata").mkdir()
    (tmp_path / "metadata" / "markets.json").write_text(json.dumps(registry()), encoding="utf-8")
    now = 1_800_000_000
    monkeypatch.setattr(pp.time, "time", lambda: now)
    pages = {COND_A: as_api_text([v2_trade(now - 60, n=1), v2_trade(now - 7200, n=2)], False, None),
             COND_B: as_api_text([v2_trade(now - 30, COND_B, n=3)], False, None)}

    def fake(session, method, url, *, params=None, body=None, parse_float=None):
        return json.loads(pages[params["condition_id"]], parse_float=parse_float)

    monkeypatch.setattr(pp, "request_json", fake)
    with caplog.at_level(logging.INFO, logger="pull_polymarket"):
        assert pp.main(["backfill", "--hours", "1", "--outdir", str(tmp_path)]) == 0
    files = list((tmp_path / "outbox" / "ready").glob("trades_*_backfill.jsonl"))
    lines = [json.loads(line) for line in files[0].read_text(encoding="utf-8").splitlines()]
    assert len(files) == 1 and len(lines) == 2  # the 2-hour-old trade is outside --hours 1
    assert all(list(r) == list(V1_RECORD) and r["valid"] for r in lines)
    assert "backfill " in caplog.text and "2 trades ->" in caplog.text
