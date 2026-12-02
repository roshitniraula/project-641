"""Unit tests for the K2 health probes, with urllib and kafka monkeypatched.

    cd dashboard && python -m pytest -q tests/test_sources.py
"""

import io
import json
import sys
import urllib.error
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import sources  # noqa: E402
from config import Settings  # noqa: E402


@pytest.fixture
def settings():
    return Settings()


class _Resp(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def patch_urls(monkeypatch, routes):
    def _open(url, timeout=None):
        assert timeout == 3.0
        for key, val in routes.items():
            if key in url:
                if isinstance(val, Exception):
                    raise val
                return _Resp(json.dumps(val).encode())
        raise urllib.error.HTTPError(url, 404, "not found", {}, None)
    monkeypatch.setattr(sources.urllib.request, "urlopen", _open)


REFUSED = urllib.error.URLError(ConnectionRefusedError(111, "Connection refused"))
JMX_OK = {"beans": [{"CapacityUsed": 2e9, "CapacityTotal": 50e9, "NumLiveDataNodes": 1, "FilesTotal": 42}]}
LIST_OK = {"FileStatuses": {"FileStatus": [{"pathSuffix": d} for d in ("raw", "features", "models")]}}


# --- HDFS ---------------------------------------------------------------------------
def test_hdfs_ok(monkeypatch, settings):
    patch_urls(monkeypatch, {"/jmx": JMX_OK, "LISTSTATUS": LIST_OK})
    p = sources.probe_hdfs(settings)
    assert p.ok and p.reachable and "1 live DataNode" in p.summary and p.detail["files_total"] == 42


def test_hdfs_reachable_but_failing(monkeypatch, settings):
    jmx = {"beans": [{**JMX_OK["beans"][0], "NumLiveDataNodes": 0}]}
    patch_urls(monkeypatch, {"/jmx": jmx, "LISTSTATUS": {"FileStatuses": {"FileStatus": [{"pathSuffix": "raw"}]}}})
    p = sources.probe_hdfs(settings)
    assert not p.ok and p.reachable and p.detail["dirs_missing"] == ["features", "models"]


def test_hdfs_unreachable(monkeypatch, settings):
    patch_urls(monkeypatch, {"/jmx": REFUSED})
    p = sources.probe_hdfs(settings)
    assert not p.ok and not p.reachable and p.summary == "not running (opt-in `hadoop` profile)"


def test_hdfs_timeout_is_unreachable(monkeypatch, settings):
    patch_urls(monkeypatch, {"/jmx": TimeoutError("timed out")})
    assert not sources.probe_hdfs(settings).reachable


# --- YARN ---------------------------------------------------------------------------
APPS = {"apps": {"app": [{"id": "application_1_0001", "name": "score_windows", "state": "FINISHED",
                          "finalStatus": "SUCCEEDED", "elapsedTime": 93000}]}}


def test_yarn_ok(monkeypatch, settings):
    patch_urls(monkeypatch, {"/cluster/metrics": {"clusterMetrics": {"activeNodes": 1, "availableMB": 4096}},
                             "/cluster/apps": APPS})
    p = sources.probe_yarn(settings)
    assert p.ok and p.detail["spark_apps"][0]["finalStatus"] == "SUCCEEDED"
    assert p.detail["spark_apps"][0]["elapsed_s"] == 93.0


def test_yarn_reachable_but_failing(monkeypatch, settings):
    patch_urls(monkeypatch, {"/cluster/metrics": {"clusterMetrics": {"activeNodes": 0, "availableMB": 0}},
                             "/cluster/apps": {"apps": None}})
    p = sources.probe_yarn(settings)
    assert not p.ok and p.reachable and p.detail["spark_apps"] == []


def test_yarn_unreachable(monkeypatch, settings):
    patch_urls(monkeypatch, {"/cluster": REFUSED})
    p = sources.probe_yarn(settings)
    assert not p.reachable and "not running" in p.summary


# --- Consumer lag (kafka-python 3.x API, faked) -----------------------------------------
class FakeTP(tuple):
    def __new__(cls, topic, partition):
        return super().__new__(cls, (topic, partition))

    topic = property(lambda s: s[0])
    partition = property(lambda s: s[1])


def patch_kafka(monkeypatch, committed, end, fail_connect=False):
    import kafka

    class Admin:
        DEFAULT_CONFIG = {"bootstrap_timeout_ms": 0}

        def __init__(self, **kw):
            if fail_connect:
                raise kafka.errors.NoBrokersAvailable()

        def list_group_offsets(self, specs):
            (group,) = specs
            return {group: {FakeTP(t, p): SimpleNamespace(offset=o) for (t, p), o in committed.items()}}

        def close(self):
            pass

    class Consumer:
        DEFAULT_CONFIG = {"bootstrap_timeout_ms": 0}

        def __init__(self, **kw):
            pass

        def partitions_for_topic(self, topic):
            return {p for (t, p) in end if t == topic}

        def end_offsets(self, parts):
            return {tp: end[(tp.topic, tp.partition)] for tp in parts}

        def close(self):
            pass

    monkeypatch.setattr(kafka, "KafkaAdminClient", Admin)
    monkeypatch.setattr(kafka, "KafkaConsumer", Consumer)
    monkeypatch.setattr(kafka, "TopicPartition", FakeTP)


END = {("polymarket-trades", 0): 5000, ("polymarket-snapshots", 0): 800, ("polymarket-markets", 0): 10}


def test_lag_ok(monkeypatch, settings):
    patch_kafka(monkeypatch, {("polymarket-trades", 0): 4990, ("polymarket-snapshots", 0): 800,
                              ("polymarket-markets", 0): 10}, END)
    p = sources.probe_consumer_lag(settings)
    assert p.ok and p.summary.startswith("lag 10 messages") and p.detail["topics"]["polymarket-trades"]["lag"] == 10


def test_lag_reachable_but_behind(monkeypatch, settings):
    patch_kafka(monkeypatch, {("polymarket-trades", 0): 1000}, END)  # snapshots/markets never committed
    p = sources.probe_consumer_lag(settings)
    assert not p.ok and p.reachable and p.detail["total_lag"] == 4000 + 800 + 10


def test_lag_no_offsets_yet(monkeypatch, settings):
    patch_kafka(monkeypatch, {}, END)
    p = sources.probe_consumer_lag(settings)
    assert not p.ok and "no committed offsets" in p.summary


def test_lag_unreachable(monkeypatch, settings):
    patch_kafka(monkeypatch, {}, END, fail_connect=True)
    p = sources.probe_consumer_lag(settings)
    assert not p.ok and not p.reachable


# --- Model-run freshness ------------------------------------------------------------------
def _runs(*rows):
    df = pd.DataFrame(rows, columns=["run_id", "started_at", "status", "engine"])
    df["started_at"] = pd.to_datetime(df["started_at"], utc=True)
    return df


NOW = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)


def test_model_runs_empty_is_no_runs_yet():
    p = sources.model_run_status(pd.DataFrame(), 15, NOW)
    assert not p.reachable and p.summary == "no runs yet"


def test_model_runs_fresh_success_is_ok():
    p = sources.model_run_status(_runs(("a", NOW - timedelta(minutes=20), "succeeded", "spark-local")), 15, NOW)
    assert p.ok and "spark-local" in p.summary


def test_model_runs_stale_or_failed_is_problem():
    stale = sources.model_run_status(_runs(("a", NOW - timedelta(minutes=45), "succeeded", "spark-local")), 15, NOW)
    assert not stale.ok and stale.reachable
    failed_only = sources.model_run_status(_runs(("b", NOW - timedelta(minutes=5), "failed", "spark-local")), 15, NOW)
    assert not failed_only.ok and "no succeeded run" in failed_only.summary
    recovered = sources.model_run_status(_runs(("c", NOW - timedelta(minutes=5), "failed", "spark-local"),
                                               ("d", NOW - timedelta(minutes=20), "succeeded", "spark-yarn")), 15, NOW)
    assert recovered.ok and "last success" in recovered.summary
