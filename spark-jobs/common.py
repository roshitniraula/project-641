"""Code shared by the pandas reference scorer and the Spark MLlib scorer.

Python 3.8 syntax only: the Spark image (apache/spark:3.5.0) runs Python 3.8.10.
"""

import json
import os
from datetime import datetime, timezone

from sqlalchemy import bindparam, create_engine, text

# Activity and price features are z-scored within each market, so every market
# is compared with its own baseline; largest_trade_share is already 0-1.
FEATURES = ["z_log_volume", "z_log_trade_count", "z_unique_wallets",
            "z_price_volatility", "z_abs_price_change", "largest_trade_share"]
# Gamma has no single category field, only event tags (architecture draft §8
# leaves category OPEN). For display, take the first tag that is a broad topic.
BROAD_TAGS = ["Politics", "Crypto", "Sports", "Economy", "Culture", "Tech", "Science", "Business"]
MIN_ACTIVE_WINDOWS = 8  # a market needs this many windows with trades to have a baseline
# A window needs this many trades to be flagged. Scoring is unchanged: a 1-2 trade window in a
# quiet market can still score high, but it is not put in front of an analyst.
MIN_FLAG_TRADES = 3


def mysql_engine():
    return create_engine("mysql+pymysql://{}:{}@{}:{}/{}".format(
        os.getenv("MYSQL_USER", "app"), os.getenv("MYSQL_PASSWORD", "apppass"),
        os.getenv("MYSQL_HOST", "127.0.0.1"), os.getenv("MYSQL_PORT", "3306"),
        os.getenv("MYSQL_DATABASE", "polymarket")))


def category(tags):
    return next((t for t in tags if t in BROAD_TAGS), tags[0] if tags else None)


def parse_end_date(value):
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc).replace(tzinfo=None)
    except (AttributeError, ValueError):
        return None


def write_mysql(engine, markets, odds, flagged, scored_ids, start, end, run_id=None):
    """Replace the scored markets' flagged windows in [start, end); with `markets`, upsert those rows first.

    `flagged` is a pandas DataFrame whose window_start/window_end are tz-aware UTC; `start` and
    `end` are naive UTC datetimes. Flags outside [start, end) are kept, so a scheduled 24 h run
    doesn't erase older flags (and the dashboard's history) every 15 minutes.
    With `run_id`, each row's features JSON also records the scoring run.
    """
    market_rows = [{
        "market_id": m["market_id"],
        "condition_id": m["condition_id"],
        "asset_id": m["asset_id"],
        "question": m.get("question"),
        "category": category(m.get("tags") or []),
        "tags": json.dumps(m.get("tags") or [], ensure_ascii=False),
        "resolution_date": parse_end_date(m.get("end_date")),
        "current_odds": odds.get(m["market_id"]),
        "rules_text": m.get("description"),
    } for m in (markets or {}).values()]
    window_rows = []
    for r in flagged.itertuples():
        features = {f: round(float(getattr(r, f)), 4) for f in FEATURES}
        features.update({
            "unique_wallets": int(r.unique_wallets),
            "price_volatility": round(float(r.price_volatility), 4),
            "abs_price_change": round(float(r.abs_price_change), 4),
            "cluster": int(r.cluster),
        })
        if run_id is not None:
            features["run_id"] = run_id
        window_rows.append({
            "market_id": r.market_id,
            "window_start": r.window_start.tz_convert(None).to_pydatetime(),
            "window_end": r.window_end.tz_convert(None).to_pydatetime(),
            "anomaly_score": round(float(r.anomaly_score), 3),
            "trade_count": int(r.trade_count),
            "volume": round(float(r.volume), 2),
            "z_score_volume": round(float(r.z_log_volume), 3),
            "features": json.dumps(features),
        })
    with engine.begin() as conn:
        if market_rows:
            conn.execute(text("""
                INSERT INTO markets (market_id, condition_id, asset_id, question, category, tags,
                    resolution_date, current_odds, rules_text)
                VALUES (:market_id, :condition_id, :asset_id, :question, :category, :tags,
                    :resolution_date, :current_odds, :rules_text) AS new
                ON DUPLICATE KEY UPDATE condition_id = new.condition_id, asset_id = new.asset_id,
                    question = new.question, category = new.category, tags = new.tags,
                    resolution_date = new.resolution_date, current_odds = new.current_odds,
                    rules_text = new.rules_text"""), market_rows)
        conn.execute(text("DELETE FROM flagged_windows WHERE market_id IN :ids "
                          "AND window_start >= :start AND window_start < :end")
                     .bindparams(bindparam("ids", expanding=True)),
                     {"ids": sorted(scored_ids), "start": start, "end": end})
        if window_rows:
            conn.execute(text("""
                INSERT INTO flagged_windows
                    (market_id, window_start, window_end, anomaly_score, trade_count, volume, z_score_volume,
                     features)
                VALUES (:market_id, :window_start, :window_end, :anomaly_score, :trade_count, :volume,
                        :z_score_volume, :features)"""), window_rows)
