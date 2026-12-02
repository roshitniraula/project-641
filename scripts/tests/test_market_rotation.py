"""Market rotation in scripts/pull_polymarket.py (S2), against a small Gamma/CLOB fixture.

    python -m pytest -q scripts/tests
"""

import argparse
import json
import logging
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pull_polymarket as pp  # noqa: E402


def gamma_market(market_id, tradeable=True):
    return {
        "id": market_id, "conditionId": f"cond-{market_id}", "version": "v1",
        "question": f"Question {market_id}?", "slug": f"q-{market_id}",
        "outcomes": json.dumps(["Yes", "No"]), "clobTokenIds": json.dumps([f"yes-{market_id}", f"no-{market_id}"]),
        "active": tradeable, "closed": not tradeable, "acceptingOrders": tradeable, "enableOrderBook": True,
    }


# Three events with tradeable markets. E2's first market is r2, already in the registry
# (filed there under event E8), so it must be skipped by market id, not by event.
EVENTS = [
    {"id": "E1", "title": "Event 1", "tags": [{"label": "Politics"}],
     "markets": [gamma_market("m11"), gamma_market("m12")]},
    {"id": "E2", "title": "Event 2", "tags": [{"label": "Crypto"}],
     "markets": [gamma_market("r2"), gamma_market("m21"), gamma_market("m22")]},
    {"id": "E3", "title": "Event 3", "tags": [],
     "markets": [gamma_market("m31"), gamma_market("m32", tradeable=False), gamma_market("m33")]},
]
# Gamma /markets/<id> for the registry's markets: r3 has just closed.
STATUS = {"r1": gamma_market("r1"), "r2": gamma_market("r2"), "r3": gamma_market("r3", tradeable=False),
          "r4": gamma_market("r4", tradeable=False)}


class FakeGamma:
    def __init__(self, fail_discovery=False):
        self.fail_discovery = fail_discovery
        self.calls = []

    def __call__(self, session, method, url, *, params=None, body=None, parse_float=None):
        self.calls.append((method, url))
        if url.endswith("/events/keyset"):
            if self.fail_discovery:
                raise pp.FetchError("HTTP 503 after 3 attempts")
            return {"events": EVENTS, "next_cursor": None}
        if "/markets/" in url:
            return STATUS[url.rsplit("/", 1)[1]]
        if url.endswith("/books"):
            return [{"asset_id": b["token_id"], "timestamp": "1764547200000",
                     "bids": [{"price": "0.40", "size": "10"}], "asks": [{"price": "0.42", "size": "10"}]}
                    for b in body]
        raise AssertionError(f"unexpected request {method} {url}")

    def discovery_calls(self):
        return [u for _, u in self.calls if u.endswith("/events/keyset")]


def registry_market(market_id, event_id, status):
    return {"market_id": market_id, "condition_id": f"cond-{market_id}", "asset_id": f"yes-{market_id}",
            "outcome": "Yes", "status": status, "event_id": event_id, "question": f"Question {market_id}?"}


def make_collector(tmp_path, statuses, target=4, max_per_event=1):
    registry = {"schema_version": 1, "discovery": {"order": "volume24hr", "max_per_event": max_per_event},
                "markets": [registry_market(f"r{i}", event, status)
                            for i, (event, status) in enumerate(zip(["E1", "E8", "E9", "E10"], statuses), 1)]}
    path = tmp_path / "metadata" / "markets.json"
    pp.save_registry(path, registry)
    collector = pp.Collector(None, registry, path, tmp_path, 30.0, True, target_active=target)
    return collector, path


@pytest.fixture
def gamma(monkeypatch):
    fake = FakeGamma()
    monkeypatch.setattr(pp, "request_json", fake)
    return fake


def test_rotation_replaces_stopped_markets(tmp_path, gamma, caplog):
    caplog.set_level(logging.INFO, logger=pp.log.name)
    # r3 is active in the registry but Gamma says it closed; r4 stopped earlier
    collector, path = make_collector(tmp_path, ["active", "active", "active", "stopped"])
    collector.refresh_status()
    collector.rotate()

    markets = json.loads(path.read_text())["markets"]
    ids = [m["market_id"] for m in markets]
    added = markets[4:]
    assert ids[:4] == ["r1", "r2", "r3", "r4"]               # stopped markets stay in the registry
    assert [m["market_id"] for m in added] == ["m21", "m31"]  # exactly the 2 missing
    assert not {m["market_id"] for m in added} & {"r1", "r2", "r3", "r4"}
    assert not {m["event_id"] for m in added} & {"E1", "E8", "E9", "E10"}
    assert all(m["status"] == "active" and m["added_at"] for m in added)
    assert sum(m["status"] == "active" for m in markets) == 4
    assert "rotation: added 2 market(s): m21, m31" in caplog.text
    # their trade cursor starts one interval back, like the markets present at startup
    assert collector.trade_since["cond-m21"] == collector.trade_since["cond-r1"]
    # r4 was already stopped, so its status isn't checked again
    assert ("GET", f"{pp.GAMMA_URL}/markets/r4") not in gamma.calls


def test_without_the_event_cap_only_market_ids_are_excluded(tmp_path, gamma):
    collector, path = make_collector(tmp_path, ["active", "active", "stopped", "stopped"], max_per_event=0)
    collector.rotate()
    assert [m["market_id"] for m in collector.markets[4:]] == ["m11", "m12"]


def test_nothing_stopped_means_no_discovery(tmp_path, gamma, monkeypatch):
    monkeypatch.setitem(STATUS, "r3", gamma_market("r3"))
    monkeypatch.setitem(STATUS, "r4", gamma_market("r4"))
    collector, path = make_collector(tmp_path, ["active", "active", "active", "active"])
    before = path.read_text()
    collector.refresh_status()
    collector.rotate()
    assert gamma.discovery_calls() == []
    assert len(collector.markets) == 4
    after = json.loads(path.read_text())["markets"]
    assert [m["market_id"] for m in after] == [m["market_id"] for m in json.loads(before)["markets"]]


def test_discovery_error_leaves_the_registry_unchanged(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(pp, "request_json", FakeGamma(fail_discovery=True))
    collector, path = make_collector(tmp_path, ["active", "active", "stopped", "stopped"])
    before = path.read_text()
    collector.rotate()
    assert path.read_text() == before
    assert len(collector.markets) == 4
    assert "rotation: discovery failed" in caplog.text


def test_stopped_markets_get_no_snapshot_records(tmp_path, gamma):
    collector, _ = make_collector(tmp_path, ["active", "active", "stopped", "stopped"])
    records = collector.collect_snapshots("run:000001")
    assert [r["market_id"] for r in records] == ["r1", "r2"]
    assert all(r["valid"] for r in records)


def test_rotation_skips_markets_that_end_soon(tmp_path, gamma, monkeypatch):
    from datetime import UTC, datetime, timedelta
    soon = (datetime.now(UTC) + timedelta(hours=3)).strftime("%Y-%m-%dT%H:%M:%SZ")
    later = (datetime.now(UTC) + timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    e2 = {**EVENTS[1], "markets": [{**gamma_market("m21"), "endDate": soon}, {**gamma_market("m22"), "endDate": later}]}
    monkeypatch.setattr(sys.modules[__name__], "EVENTS", [EVENTS[0], e2, EVENTS[2]])
    collector, _ = make_collector(tmp_path, ["active", "active", "active", "stopped"])
    collector.rotate()
    assert [m["market_id"] for m in collector.markets[4:]] == ["m22"]
    # discover is unchanged: it still takes the first market of the event
    args = argparse.Namespace(limit=3, order="volume24hr", max_per_event=1, outdir=tmp_path / "d")
    assert pp.cmd_discover(args) == 0
    assert [m["market_id"] for m in json.loads((tmp_path / "d/metadata/markets.json").read_text())["markets"]] \
        == ["m11", "m21", "m31"]


def test_discover_selects_the_same_markets(tmp_path, gamma):
    args = argparse.Namespace(limit=3, order="volume24hr", max_per_event=1, outdir=tmp_path)
    assert pp.cmd_discover(args) == 0
    registry = json.loads((tmp_path / "metadata" / "markets.json").read_text())
    assert [m["market_id"] for m in registry["markets"]] == ["m11", "r2", "m31"]
    assert registry["discovery"] == {"order": "volume24hr", "max_per_event": 1}
