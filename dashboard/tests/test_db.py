"""Schema-tolerance tests for db.py, run on in-memory SQLite (no Docker needed).

    cd dashboard && python -m pytest -q
"""

import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import sqlalchemy as sa

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import db  # noqa: E402
from config import Settings  # noqa: E402


@pytest.fixture
def settings(tmp_path, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{tmp_path / 't.db'}")
    return Settings()


def _exec(engine, *stmts):
    with engine.begin() as c:
        for s in stmts:
            c.execute(sa.text(s))


def test_plan_schema_with_join(settings):
    e = db.make_engine(settings)
    _exec(e,
          "CREATE TABLE markets (market_id TEXT PRIMARY KEY, question TEXT, category TEXT)",
          "CREATE TABLE flagged_windows (id INTEGER PRIMARY KEY, market_id TEXT, window_start DATETIME,"
          " window_end DATETIME, anomaly_score REAL, trade_count INTEGER)",
          "INSERT INTO markets VALUES ('m1','Q one','Politics')",
          "INSERT INTO flagged_windows VALUES (1,'m1','2026-10-01 10:00:00','2026-10-01 10:15:00',2.5,40),"
          " (2,'m1','2026-10-02 10:00:00','2026-10-02 10:15:00',4.0,90),"
          " (3,'m2','2026-10-03 10:00:00','2026-10-03 10:15:00',3.0,10)")
    s = db.discover_schema(e, settings)
    df = db.fetch_flagged(e, s)
    assert list(df["anomaly_score"]) == [4.0, 3.0, 2.5]          # ORDER BY score DESC
    assert df.loc[df.market_id == "m2", "question"].item() == "m2"  # no metadata -> falls back to id
    assert df.loc[df.market_id == "m2", "category"].item() == "Uncategorized"
    assert str(df["window_start"].dt.tz) == "UTC"
    since = datetime(2026, 10, 2, tzinfo=timezone.utc)
    assert len(db.fetch_flagged(e, s, since=since)) == 2           # WHERE pushed into SQL
    assert len(db.fetch_flagged(e, s, min_score=3.0)) == 2


def test_aliases_json_features_epoch_and_no_markets(settings):
    e = db.make_engine(settings)
    now = datetime.now(timezone.utc)
    feats = json.dumps({"num_trades": 12, "volatility": 0.07, "z_volume": 5.5})
    _exec(e, "CREATE TABLE flagged_windows (condition_id TEXT, start_ts INTEGER, score REAL, features_json TEXT)",
          f"INSERT INTO flagged_windows VALUES ('c1', {int(now.timestamp())}, 3.3, '{feats}'),"
          f" ('c1', {int((now - timedelta(days=10)).timestamp())}, 2.1, 'not json')")
    s = db.discover_schema(e, settings)
    assert s.markets is None and not s.flagged.time_is_datetime
    df = db.fetch_flagged(e, s, since=now - timedelta(days=1))
    assert len(df) == 1                                          # epoch filtered in pandas
    row = df.iloc[0]
    assert row["trade_count"] == 12 and row["volume_z"] == 5.5 and row["price_volatility"] == 0.07
    assert "features" not in df.columns
    assert row["window_key"].startswith("c1|")                   # composite key


def test_missing_required_column_explains_itself(settings):
    e = db.make_engine(settings)
    _exec(e, "CREATE TABLE flagged_windows (market_id TEXT, window_start DATETIME)")
    with pytest.raises(db.SchemaError, match="anomaly_score"):
        db.discover_schema(e, settings)


def test_missing_table(settings):
    with pytest.raises(db.SchemaError, match="not found"):
        db.discover_schema(db.make_engine(settings), settings)


def test_reviews_upsert(settings):
    e = db.make_engine(settings)
    db.save_review(e, settings, window_key="1", market_id="m1", verdict="unsure")
    db.save_review(e, settings, window_key="1", market_id="m1", verdict="plausible", note="debate")
    r = db.fetch_reviews(e, settings)
    assert len(r) == 1 and r.iloc[0]["verdict"] == "plausible"


def test_window_key_survives_rerun(settings):
    """score_windows_local.py deletes + re-inserts rows; the key must not change."""
    e = db.make_engine(settings)
    _exec(e, "CREATE TABLE flagged_windows (id INTEGER PRIMARY KEY, market_id TEXT, window_start DATETIME, anomaly_score REAL)",
          "INSERT INTO flagged_windows VALUES (1, 'm1', '2026-10-01 10:00:00', 3.0)")
    k1 = db.fetch_flagged(e, db.discover_schema(e, settings)).iloc[0]["window_key"]
    _exec(e, "DELETE FROM flagged_windows", "INSERT INTO flagged_windows VALUES (7, 'm1', '2026-10-01 10:00:00', 3.4)")
    k2 = db.fetch_flagged(e, db.discover_schema(e, settings)).iloc[0]["window_key"]
    assert k1 == k2 == "m1|2026-10-01T10:00:00Z"


# --- model_runs (Phase 2 K1) -------------------------------------------------------
def test_fetch_model_runs_missing_table_is_empty(settings):
    df = db.fetch_model_runs(db.make_engine(settings), settings)
    assert df.empty and list(df.columns) == db.MODEL_RUN_COLUMNS


def test_fetch_model_runs_parses_json_newest_first(settings):
    e = db.make_engine(settings)
    _exec(e,
          "CREATE TABLE model_runs (run_id TEXT PRIMARY KEY, started_at DATETIME, finished_at DATETIME,"
          " status TEXT, engine TEXT, spark_app_id TEXT, window_minutes INT, hours_scored REAL,"
          " period_start DATETIME, period_end DATETIME, k INT, k_source TEXT, elbow TEXT, cluster_shares TEXT,"
          " threshold REAL, markets_scored INT, windows_scored INT, windows_flagged INT, model_path TEXT,"
          " features_path TEXT, error TEXT)",
          "INSERT INTO model_runs (run_id, started_at, status, engine, window_minutes, hours_scored, k, elbow,"
          " cluster_shares, threshold) VALUES"
          " ('old', '2026-11-30 10:00:00', 'succeeded', 'spark-local', 15, 24, 3,"
          "  '[{\"k\": 2, \"cost\": 10.5}, {\"k\": 3, \"cost\": 6.0}]', '[0.7, 0.3]', 3.0),"
          " ('new', '2026-12-01 10:00:00', 'failed', 'spark-yarn', 15, 24, NULL, NULL, NULL, 3.0)")
    df = db.fetch_model_runs(e, settings)
    assert list(df["run_id"]) == ["new", "old"]
    old = df.iloc[1]
    assert old["elbow"] == [{"k": 2, "cost": 10.5}, {"k": 3, "cost": 6.0}]
    assert old["cluster_shares"] == [0.7, 0.3]
    assert df.iloc[0]["elbow"] is None
    assert str(df["started_at"].dt.tz) == "UTC"
    stats = {s["table"]: s for s in db.table_stats(e, None, settings)}
    assert str(stats["model_runs"]["latest"]).startswith("2026-12-01 10:00")


def test_run_id_survives_expand_features(settings):
    e = db.make_engine(settings)
    with_run = json.dumps({"trade_count": 5, "run_id": "abc-123"})
    _exec(e, "CREATE TABLE flagged_windows (market_id TEXT, window_start DATETIME, anomaly_score REAL, features TEXT)",
          f"INSERT INTO flagged_windows VALUES ('m1','2026-10-01 10:00:00',3.0,'{with_run}'),"
          " ('m2','2026-10-01 10:00:00',2.0,'{\"trade_count\": 7}')")
    df = db.fetch_flagged(e, db.discover_schema(e, settings))
    assert df.set_index("market_id").loc["m1", "run_id"] == "abc-123"
    assert df.set_index("market_id").loc["m2", "run_id"] is None
    assert df.set_index("market_id").loc["m1", "trade_count"] == 5
