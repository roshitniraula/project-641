"""Render pages headlessly with Streamlit's AppTest (no browser), against SQLite.

    cd dashboard && python -m pytest -q tests/test_pages.py
"""

import os
import subprocess
import sys
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

DASH = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(DASH))


def _run_page(db_url: str, page: str, monkeypatch, keep: tuple = ()) -> AppTest:
    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.chdir(DASH)
    # config.settings is read at import time, so drop cached modules between runs.
    for mod in ("config", "db", "state", "charts", "sources"):
        if mod not in keep:  # keep = modules the test has monkeypatched
            sys.modules.pop(mod, None)
    import streamlit as st
    st.cache_data.clear()      # caches are process-global; don't leak rows between tests
    st.cache_resource.clear()  # the engine is bound to DATABASE_URL
    at = AppTest.from_file(str(DASH / page), default_timeout=30)
    at.run()
    return at


def _all_text(at: AppTest) -> str:
    parts = []
    for kind in ("markdown", "caption", "info", "error", "warning", "title", "subheader"):
        parts += [str(e.value) for e in getattr(at, kind)]
    parts += [f"{m.label} {m.value}" for m in at.metric]
    return "\n".join(parts)


@pytest.fixture
def seeded_url(tmp_path):
    url = f"sqlite:///{tmp_path / 'seeded.db'}"
    subprocess.run([sys.executable, str(DASH / "scripts" / "seed_dev_data.py")], check=True,
                   env={**os.environ, "DATABASE_URL": url}, capture_output=True)
    return url


def test_model_page_seeded(seeded_url, monkeypatch):
    at = _run_page(seeded_url, "views/model.py", monkeypatch)
    assert not at.exception, at.exception
    text = _all_text(at)
    assert "succeeded" in text and "spark-local" in text
    assert "dev-" in text                     # the seeded run id is shown
    assert "No scoring runs yet" not in text
    assert len(at.get("plotly_chart")) == 2   # elbow + cluster shares


def test_model_page_empty(tmp_path, monkeypatch):
    at = _run_page(f"sqlite:///{tmp_path / 'empty.db'}", "views/model.py", monkeypatch)
    assert not at.exception, at.exception
    assert "No scoring runs yet" in _all_text(at)


def test_health_page_without_hadoop(tmp_path, monkeypatch):
    """Default 7 GB stack: no Hadoop, nothing running. HDFS/YARN must read ⚪ Not running."""
    import sources
    down = sources.Probe(False, sources.HADOOP_ABSENT, reachable=False)
    monkeypatch.setattr(sources, "probe_hdfs", lambda s, timeout_s=3.0: down)
    monkeypatch.setattr(sources, "probe_yarn", lambda s, timeout_s=3.0: down)
    monkeypatch.setattr(sources, "probe_kafka", lambda s, timeout_s=5.0: sources.Probe(False, "x", reachable=False))
    monkeypatch.setattr(sources, "probe_cassandra", lambda s, timeout_s=5.0: sources.Probe(False, "x", reachable=False))
    monkeypatch.setattr(sources, "probe_consumer_lag",
                        lambda s, timeout_s=5.0: sources.Probe(True, "lag 0 messages", {"total_lag": 0}))
    at = _run_page(f"sqlite:///{tmp_path / 'empty.db'}", "views/health.py", monkeypatch, keep=("sources",))
    assert not at.exception, at.exception
    table = at.dataframe[0].value.set_index("Stage")["Status"]
    assert table[table.index.str.startswith("5 · HDFS")].item() == "⚪ Not running"
    assert table[table.index.str.startswith("6 · YARN")].item() == "⚪ Not running"
    assert table[table.index.str.startswith("4 · Spark")].item() == "⚪ No runs yet"
    assert table[table.index.str.startswith("1b")].item() == "🟢 OK"
