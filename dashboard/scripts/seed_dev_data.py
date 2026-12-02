"""Create sample `markets` + `flagged_windows` rows so the dashboard can be built
and demoed before the Spark job writes real results.

    python scripts/seed_dev_data.py            # uses MYSQL_* env vars (default host 'mysql')
    MYSQL_HOST=localhost python scripts/seed_dev_data.py
    python scripts/seed_dev_data.py --remove   # delete the sample rows and stop

Safe to run against the team schema and safe to re-run: it only CREATEs tables
that don't exist yet, and it replaces only rows whose market_id starts with
'dev-' (real data is never touched). Once Person 2's sql/ schema exists, this script fills those
tables if the column names match the build plan, and otherwise tells you which
ones it can't fill.

One market ("dev-debate") has a planted news-driven spike, so the Validation
page's known-event check has something to catch.

It also seeds 3 `model_runs` rows (run_id 'dev-…', 36 characters) for the Model
page: 2 succeeded (spark-local, spark-yarn) and 1 failed. On MySQL the table is
owned by the mysql-migrate job (sql/03_model_runs.sql, with CHECK constraints),
so if it's missing the runs are skipped with a warning. On SQLite it is created
here with the CONTRACTS §5 columns.
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import sqlalchemy as sa

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from config import settings  # noqa: E402
import db  # noqa: E402

MARKETS = [
    ("dev-debate", "Will Candidate A lead the polling average after the October debate?", "Politics", 0.71,
     "Resolves YES if Candidate A leads the RCP polling average 7 days after the debate. "
     "Source: RealClearPolitics. Ties resolve NO."),
    ("dev-btc", "Will Bitcoin close above $150k on December 31?", "Crypto", 0.34,
     "Resolves YES if the Coinbase BTC-USD daily close on Dec 31 (UTC) is strictly above $150,000."),
    ("dev-fed", "Will the Fed cut rates at the November FOMC meeting?", "Economics", 0.58,
     "Resolves YES if the FOMC statement announces a reduction to the federal funds target range."),
    ("dev-ucl", "Will Real Madrid win the Champions League?", "Sports", 0.19,
     "Resolves YES if Real Madrid wins the 2026–27 UEFA Champions League final."),
    ("dev-ai", "Will a frontier AI lab release a new flagship model before November?", "Tech", 0.82,
     "Resolves YES on an official public release announcement before Nov 1, 2026 (UTC)."),
    ("dev-oscar", "Will the Best Picture winner be a streaming release?", "Culture", 0.27,
     "Resolves YES if the film awarded Best Picture premiered on a streaming service."),
]

metadata = sa.MetaData()
markets_t = sa.Table(
    settings.markets_table, metadata,
    sa.Column("market_id", sa.String(100), primary_key=True),
    sa.Column("question", sa.String(500), nullable=False),
    sa.Column("category", sa.String(100)),
    sa.Column("end_date", sa.DateTime),
    sa.Column("current_odds", sa.Float),
    sa.Column("description", sa.Text),
    sa.Column("slug", sa.String(255)),
)
flagged_t = sa.Table(
    settings.flagged_table, metadata,
    sa.Column("id", sa.Integer, primary_key=True, autoincrement=True),
    sa.Column("market_id", sa.String(100), nullable=False, index=True),
    sa.Column("window_start", sa.DateTime, nullable=False, index=True),
    sa.Column("window_end", sa.DateTime, nullable=False),
    sa.Column("anomaly_score", sa.Float, nullable=False),
    sa.Column("cluster_id", sa.Integer),
    sa.Column("trade_count", sa.Integer),
    sa.Column("volume", sa.Float),
    sa.Column("volume_usd", sa.Float),
    sa.Column("price_volatility", sa.Float),
    sa.Column("largest_trade_share", sa.Float),
    sa.Column("unique_wallets", sa.Integer),
    sa.Column("volume_z", sa.Float),
    sa.Column("features", sa.Text),  # JSON copy, mirrors what a Spark job might write
    sa.Column("flagged_at", sa.DateTime),
)

# CONTRACTS §5. Created only on SQLite; on MySQL, mysql-migrate owns it.
model_runs_t = sa.Table(
    settings.model_runs_table, sa.MetaData(),
    sa.Column("run_id", sa.String(36), primary_key=True),
    sa.Column("started_at", sa.DateTime, nullable=False),
    sa.Column("finished_at", sa.DateTime),
    sa.Column("status", sa.String(16), nullable=False),
    sa.Column("engine", sa.String(16), nullable=False),
    sa.Column("spark_app_id", sa.String(64)),
    sa.Column("window_minutes", sa.Integer, nullable=False),
    sa.Column("hours_scored", sa.Float, nullable=False),
    sa.Column("period_start", sa.DateTime),
    sa.Column("period_end", sa.DateTime),
    sa.Column("k", sa.Integer),
    sa.Column("k_source", sa.String(8)),
    sa.Column("elbow", sa.JSON),
    sa.Column("cluster_shares", sa.JSON),
    sa.Column("threshold", sa.Float, nullable=False),
    sa.Column("markets_scored", sa.Integer),
    sa.Column("windows_scored", sa.Integer),
    sa.Column("windows_flagged", sa.Integer),
    sa.Column("model_path", sa.String(255)),
    sa.Column("features_path", sa.String(255)),
    sa.Column("error", sa.Text),
)


def dev_run_id(rng: random.Random) -> str:
    """'dev-' + 32 hex chars = 36 characters, the width of run_id CHAR(36)."""
    return "dev-" + uuid.UUID(int=rng.getrandbits(128)).hex


def make_runs(now: datetime, rng: random.Random) -> list[dict]:
    def elbow(costs):
        return [{"k": k, "cost": c} for k, c in zip(range(2, 2 + len(costs)), costs)]

    t1 = now - timedelta(minutes=12)   # newest: local mode, succeeded
    t2 = now - timedelta(hours=2)      # failed
    t3 = now - timedelta(hours=6)      # YARN, succeeded
    base = {"window_minutes": 15, "hours_scored": 24.0, "threshold": 3.0, "k_source": "elbow"}
    return [
        {**base, "run_id": dev_run_id(rng), "started_at": t1, "finished_at": t1 + timedelta(seconds=94),
         "status": "succeeded", "engine": "spark-local", "spark_app_id": "local-1764600000000",
         "period_start": t1 - timedelta(hours=24), "period_end": t1, "k": 4,
         "elbow": elbow([5210.4, 3120.8, 1985.2, 1730.5, 1622.9, 1571.3, 1540.0]),
         "cluster_shares": [0.58, 0.27, 0.12, 0.03], "markets_scored": 6, "windows_scored": 576,
         "windows_flagged": 23, "model_path": "file:///app/data/models/dev-local",
         "features_path": "file:///app/data/features/dev-local", "error": None},
        {**base, "run_id": dev_run_id(rng), "started_at": t2, "finished_at": t2 + timedelta(seconds=31),
         "status": "failed", "engine": "spark-local", "spark_app_id": "local-1764592800000",
         "period_start": t2 - timedelta(hours=24), "period_end": t2, "k": 4,
         "elbow": elbow([5388.0, 3260.1, 2047.9, 1791.4, 1680.2, 1622.5, 1590.8]),
         "cluster_shares": None, "markets_scored": 6, "windows_scored": None,
         "windows_flagged": None, "model_path": None, "features_path": None,
         "error": "Writing flagged_windows failed: Communications link failure (MySQL restarting); "
                  "the next scheduled run retries"},
        {**base, "run_id": dev_run_id(rng), "started_at": t3, "finished_at": t3 + timedelta(seconds=212),
         "status": "succeeded", "engine": "spark-yarn", "spark_app_id": "application_1764570000000_0003",
         "period_start": t3 - timedelta(hours=24), "period_end": t3, "k": 5,
         "elbow": elbow([6034.1, 3902.7, 2511.6, 1804.3, 1690.2, 1633.8, 1601.5]),
         "cluster_shares": [0.44, 0.31, 0.16, 0.06, 0.03], "markets_scored": 6, "windows_scored": 576,
         "windows_flagged": 19, "model_path": "hdfs:///polymarket/models/dev-yarn",
         "features_path": "hdfs:///polymarket/features/dev-yarn", "error": None},
    ]


def make_windows(now: datetime, rng: random.Random) -> list[dict]:
    rows = []
    for mid, *_ in MARKETS:
        for _ in range(rng.randint(3, 9)):
            start = (now - timedelta(minutes=15 * rng.randint(4, 4 * 24 * 21))).replace(second=0, microsecond=0)
            start -= timedelta(minutes=start.minute % 15)
            rows.append(_window(mid, start, score=rng.uniform(2.0, 3.6), rng=rng, now=now))
    # Planted news event: debate night, three days ago, 21:00–22:00 UTC. Big, crowded, volatile.
    debate = (now - timedelta(days=3)).replace(hour=21, minute=0, second=0, microsecond=0)
    for i, s in enumerate([4.2, 6.8, 5.1, 3.4]):
        rows.append(_window("dev-debate", debate + timedelta(minutes=15 * i), score=s, rng=rng, now=now, spike=True))
    # One whale: a single huge trade, few wallets (high concentration, low trade count).
    whale = (now - timedelta(hours=30)).replace(minute=15, second=0, microsecond=0)
    rows.append(_window("dev-btc", whale, score=5.6, rng=rng, now=now, whale=True))
    return rows


def _window(mid, start, score, rng, now, spike=False, whale=False):
    if spike:
        tc, vol, volat, share, wallets = rng.randint(380, 620), rng.uniform(1.8e5, 4e5), rng.uniform(0.06, 0.11), rng.uniform(0.05, 0.12), rng.randint(150, 260)
    elif whale:
        tc, vol, volat, share, wallets = 9, 2.4e5, 0.03, 0.91, 4
    else:
        tc, vol, volat, share, wallets = rng.randint(15, 160), rng.uniform(4e3, 6e4), rng.uniform(0.005, 0.04), rng.uniform(0.08, 0.5), rng.randint(6, 70)
    vz = round(min(12.0, score * rng.uniform(0.7, 1.4) + (3 if spike or whale else 0)), 2)
    feats = {"trade_count": tc, "volume": round(vol, 2), "volume_usd": round(vol, 2), "price_volatility": round(volat, 4),
             "largest_trade_share": round(share, 3), "unique_wallets": wallets, "volume_z": vz}
    return {
        "market_id": mid, "window_start": start, "window_end": start + timedelta(minutes=15),
        "anomaly_score": round(score, 3), "cluster_id": rng.randint(0, 4), **feats,
        "features": dict(feats), "flagged_at": min(now, start + timedelta(minutes=rng.randint(20, 90))),
    }


def _json_ready(table: sa.Table, row: dict) -> dict:
    """Dicts/lists go to JSON columns as-is (SQLAlchemy serialises them once, so MySQL
    stores real JSON). Passing a json.dumps() string there would store a quoted
    string. Text columns get the serialised form."""
    out = {}
    for k, v in row.items():
        if isinstance(v, (dict, list)) and not isinstance(table.c[k].type, sa.JSON):
            v = json.dumps(v)
        out[k] = v
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--remove", action="store_true", help="delete the dev- sample rows and exit")
    ap.add_argument("--seed", type=int, default=7)
    args = ap.parse_args()

    engine = sa.create_engine(settings.database_url)
    insp = sa.inspect(engine)
    existing = set(insp.get_table_names())
    created = [t.name for t in metadata.sorted_tables if t.name not in existing]
    metadata.create_all(engine, checkfirst=True)
    is_sqlite = engine.dialect.name == "sqlite"
    has_runs = settings.model_runs_table in existing
    if not has_runs and is_sqlite and not args.remove:
        model_runs_t.create(engine)
        created.append(model_runs_t.name)
        has_runs = True

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rng = random.Random(args.seed)
    # sql/01_markets.sql requires condition_id and asset_id; placeholders keep dev- rows insertable.
    market_rows = [{"market_id": m, "question": q, "category": c, "current_odds": o, "description": d,
                    "end_date": now + timedelta(days=rng.randint(10, 120)), "slug": None,
                    "condition_id": f"{m}-condition", "asset_id": f"{m}-asset"}
                   for m, q, c, o, d in MARKETS]
    window_rows = make_windows(now, rng)
    run_rows = make_runs(now, rng)
    # Tag a few windows with the first succeeded run, as the Spark job does (CONTRACTS §5).
    for r in window_rows[:: max(1, len(window_rows) // 6)]:
        r["features"]["run_id"] = run_rows[0]["run_id"]

    with engine.begin() as conn:
        conn.execute(sa.delete(flagged_t).where(flagged_t.c.market_id.like("dev-%")))
        conn.execute(sa.delete(markets_t).where(markets_t.c.market_id.like("dev-%")))
        if has_runs:
            conn.execute(sa.delete(model_runs_t).where(model_runs_t.c.run_id.like("dev-%")))
        if args.remove:
            print("removed dev- sample rows" + ("" if has_runs else f" (no `{settings.model_runs_table}` table)"))
            return
        for table, rows in ((markets_t, market_rows), (flagged_t, window_rows)):
            real = {c["name"] for c in sa.inspect(conn).get_columns(table.name)}
            # Map our sample keys onto whatever names the team's table uses
            # (e.g. volume_z -> z_score_volume, description -> rules_text).
            aliases = db.MARKET_ALIASES if table is markets_t else {**db.FLAGGED_ALIASES, **db.FEATURE_ALIASES}
            aliases = {**aliases, "end_date": aliases.get("end_date", []), "description": aliases.get("description", [])}
            rename = {}
            for key in rows[0]:
                if key in real:
                    rename[key] = key
                    continue
                for cand in aliases.get(key, []):
                    if cand in real and cand not in rename.values():
                        rename[key] = cand
                        break
            skipped = sorted(set(rows[0]) - set(rename))
            if skipped:
                print(f"note: `{table.name}` has no column(s) for {skipped}; leaving them out")
            rows = [{rename[k]: v for k, v in r.items() if k in rename} for r in rows]
            live = sa.Table(table.name, sa.MetaData(), autoload_with=conn)  # the real columns, whatever they are named
            conn.execute(sa.insert(live), [_json_ready(live, r) for r in rows])
        if has_runs:
            live = sa.Table(settings.model_runs_table, sa.MetaData(), autoload_with=conn)
            conn.execute(sa.insert(live), [_json_ready(live, r) for r in run_rows])

    print(f"database: {settings.database_label}")
    if created:
        print(f"created tables: {created}")
    print(f"inserted {len(market_rows)} markets and {len(window_rows)} flagged windows (market_id 'dev-*').")
    if has_runs:
        print(f"inserted {len(run_rows)} model runs (run_id 'dev-*').")
    else:
        print(f"warning: no `{settings.model_runs_table}` table; skipped the model runs. It is created by the "
              "mysql-migrate job (sql/03_model_runs.sql): run `docker compose up -d mysql-migrate`.")


if __name__ == "__main__":
    main()
