#!/usr/bin/env python3
"""Local prototype of the batch scorer: pandas + numpy, no Spark.

Reads trades from Cassandra (the pipeline's raw trade log) and markets from
MySQL, or, with --source files, straight from the data puller's files.
Windowing, features and K-means scoring follow spark-jobs/README.md, so
porting this to Spark MLlib is mechanical.

    python spark-jobs/score_windows_local.py                       # Cassandra + MySQL
    python spark-jobs/score_windows_local.py --source files --data data

Writes with the dashboard's MYSQL_* settings (same defaults as dashboard/app.py):
    markets          upserted from <data>/metadata/markets.json (--source files only;
                     in the pipeline streaming/consumer.py owns this table)
    flagged_windows  replaced for every market this run scores
"""

import argparse
import json
import os
import sys
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import pandas as pd
from sqlalchemy import bindparam, create_engine, text

# Activity and price features are z-scored within each market, so every market
# is compared with its own baseline; largest_trade_share is already 0-1.
FEATURES = ["z_log_volume", "z_log_trade_count", "z_unique_wallets",
            "z_price_volatility", "z_abs_price_change", "largest_trade_share"]
# Gamma has no single category field, only event tags (architecture draft §8
# leaves category OPEN). For display, take the first tag that is a broad topic.
BROAD_TAGS = ["Politics", "Crypto", "Sports", "Economy", "Culture", "Tech", "Science", "Business"]
MIN_ACTIVE_WINDOWS = 8  # a market needs this many windows with trades to have a baseline


def load_records(ready_dir, prefix, markets):
    """Valid records for registry markets, de-duplicated by record_id across files."""
    records = {}
    for path in sorted(ready_dir.glob(f"{prefix}_*.jsonl")):
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                record = json.loads(line)
                if record.get("valid") and record.get("market_id") in markets:
                    records[record["record_id"]] = record
    return list(records.values())


def mysql_engine():
    return create_engine("mysql+pymysql://{}:{}@{}:{}/{}".format(
        os.getenv("MYSQL_USER", "app"), os.getenv("MYSQL_PASSWORD", "apppass"),
        os.getenv("MYSQL_HOST", "127.0.0.1"), os.getenv("MYSQL_PORT", "3306"),
        os.getenv("MYSQL_DATABASE", "polymarket")))


def load_markets_mysql(engine):
    """Markets the consumer has stored, keyed like the puller's registry entries."""
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT market_id, question FROM markets")).mappings().all()
    return {r["market_id"]: dict(r) for r in rows}


def load_trades_cassandra(markets, start):
    """Valid trades since `start`, one partition read per market, shaped like the puller's records."""
    from cassandra.cluster import Cluster  # only needed for this source

    cluster = Cluster([os.getenv("CASSANDRA_HOST", "localhost")], port=int(os.getenv("CASSANDRA_PORT", "9042")))
    try:
        session = cluster.connect(os.getenv("CASSANDRA_KEYSPACE", "polymarket"))
        query = session.prepare(
            "SELECT market_id, traded_at, record_id, outcome, price, size, proxy_wallet, valid "
            "FROM trades_by_market WHERE market_id = ? AND traded_at >= ?")
        since = start.tz_convert(None).to_pydatetime()
        trades = []
        for market_id in markets:
            for r in session.execute(query, (market_id, since)):
                if r.valid:
                    trades.append({
                        "market_id": r.market_id, "record_id": r.record_id, "outcome": r.outcome,
                        "price": r.price, "size": r.size, "proxy_wallet": r.proxy_wallet,
                        "source_timestamp_s": int(r.traded_at.replace(tzinfo=UTC).timestamp()),
                    })
        return trades
    finally:
        cluster.shutdown()


def window_features(trades, markets, start, end, minutes):
    """One row per (market, window) in [start, end), including windows with no trades."""
    df = pd.DataFrame(trades)
    df["ts"] = pd.to_datetime(df["source_timestamp_s"].astype("int64"), unit="s", utc=True)
    # record_id breaks ties within a second, so first/last price don't depend on the source's row order.
    df = df[(df["ts"] >= start) & (df["ts"] < end)].sort_values(["ts", "record_id"])
    df["price"] = df["price"].astype(float)
    df["size"] = df["size"].astype(float)
    df["notional"] = df["price"] * df["size"]
    # A NO-token trade at p is a YES price of 1 - p; use YES prices for movement.
    is_yes = df["outcome"].str.lower() == "yes"
    df["yes_price"] = np.where(is_yes, df["price"], 1 - df["price"])
    df["window_start"] = df["ts"].dt.floor(f"{minutes}min")

    agg = df.groupby(["market_id", "window_start"]).agg(
        trade_count=("record_id", "size"),
        volume=("notional", "sum"),
        max_trade=("notional", "max"),
        unique_wallets=("proxy_wallet", "nunique"),
        price_volatility=("yes_price", "std"),
        first_price=("yes_price", "first"),
        last_price=("yes_price", "last"),
    )
    grid = pd.MultiIndex.from_product(
        [sorted(markets), pd.date_range(start, end, freq=f"{minutes}min", inclusive="left")],
        names=["market_id", "window_start"])
    w = agg.reindex(grid).reset_index()
    w[["trade_count", "volume", "max_trade", "unique_wallets"]] = (
        w[["trade_count", "volume", "max_trade", "unique_wallets"]].fillna(0))
    w["price_volatility"] = w["price_volatility"].fillna(0.0)
    w["abs_price_change"] = (w["last_price"] - w["first_price"]).abs().fillna(0.0)
    w["largest_trade_share"] = np.where(w["volume"] > 0, w["max_trade"] / w["volume"].where(w["volume"] > 0, 1), 0.0)
    w["window_end"] = w["window_start"] + pd.Timedelta(minutes=minutes)
    return w


def zscore_within_market(w, column):
    grouped = w.groupby("market_id")[column]
    std = grouped.transform("std").replace(0, np.nan)
    return ((w[column] - grouped.transform("mean")) / std).fillna(0.0)


def kmeans(X, k, seed, n_init=10, max_iter=100):
    """Plain k-means with k-means++ starts; returns (centroids, labels) of the lowest-inertia run."""
    rng = np.random.default_rng(seed)
    best = None
    for _ in range(n_init):
        centroids = [X[rng.integers(len(X))]]
        for _ in range(1, k):
            d2 = ((X[:, None, :] - np.array(centroids)[None]) ** 2).sum(-1).min(1)
            p = d2 / d2.sum() if d2.sum() > 0 else None
            centroids.append(X[rng.choice(len(X), p=p)])
        C = np.array(centroids)
        for _ in range(max_iter):
            labels = ((X[:, None, :] - C[None]) ** 2).sum(-1).argmin(1)
            new_C = np.array([X[labels == j].mean(0) if np.any(labels == j) else C[j] for j in range(k)])
            if np.allclose(new_C, C):
                break
            C = new_C
        inertia = ((X - C[labels]) ** 2).sum()
        if best is None or inertia < best[0]:
            best = (inertia, C, labels)
    return best[1], best[2]


def score(w, k, seed, min_cluster_share):
    """Distance from typical behaviour, as a z-score across all windows.

    Windows in small clusters (< min_cluster_share of all windows) are measured
    against the nearest large cluster, so a burst big enough to form its own
    cluster still scores as unusual (cluster-based outlier scoring).
    """
    X = w[FEATURES].to_numpy(dtype=float)
    X = (X - X.mean(0)) / np.where(X.std(0) > 0, X.std(0), 1)
    C, labels = kmeans(X, k, seed)
    shares = np.bincount(labels, minlength=k) / len(X)
    large = C[shares >= min_cluster_share]
    dist = np.sqrt(((X[:, None, :] - large[None]) ** 2).sum(-1)).min(1)
    w["cluster"] = labels
    w["anomaly_score"] = (dist - dist.mean()) / (dist.std() or 1)
    return shares


def category(tags):
    return next((t for t in tags if t in BROAD_TAGS), tags[0] if tags else None)


def latest_odds(snapshots):
    """Most recent valid YES midpoint per market. Markets without one get None, not a guess."""
    latest = {}
    for s in snapshots:
        if s["midpoint"] is not None and s["collected_at"] > latest.get(s["market_id"], ("", None))[0]:
            latest[s["market_id"]] = (s["collected_at"], s["midpoint"])
    return {m: mid for m, (_, mid) in latest.items()}


def parse_end_date(value):
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC).replace(tzinfo=None)
    except (AttributeError, ValueError):
        return None


def write_mysql(engine, markets, odds, flagged, scored_ids):
    """Replace the scored markets' flagged windows; with `markets`, upsert those rows first."""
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
    window_rows = [{
        "market_id": r.market_id,
        "window_start": r.window_start.tz_convert(None).to_pydatetime(),
        "window_end": r.window_end.tz_convert(None).to_pydatetime(),
        "anomaly_score": round(float(r.anomaly_score), 3),
        "trade_count": int(r.trade_count),
        "volume": round(float(r.volume), 2),
        "z_score_volume": round(float(r.z_log_volume), 3),
        "features": json.dumps({
            **{f: round(float(getattr(r, f)), 4) for f in FEATURES},
            "unique_wallets": int(r.unique_wallets),
            "price_volatility": round(float(r.price_volatility), 4),
            "abs_price_change": round(float(r.abs_price_change), 4),
            "cluster": int(r.cluster),
        }),
    } for r in flagged.itertuples()]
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
        conn.execute(text("DELETE FROM flagged_windows WHERE market_id IN :ids")
                     .bindparams(bindparam("ids", expanding=True)), {"ids": sorted(scored_ids)})
        if window_rows:
            conn.execute(text("""
                INSERT INTO flagged_windows
                    (market_id, window_start, window_end, anomaly_score, trade_count, volume, z_score_volume,
                     features)
                VALUES (:market_id, :window_start, :window_end, :anomaly_score, :trade_count, :volume,
                        :z_score_volume, :features)"""), window_rows)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--source", choices=["cassandra", "files"], default="cassandra",
                        help="read trades from Cassandra and markets from MySQL (default), "
                             "or both from the puller's files")
    parser.add_argument("--data", type=Path, default=Path("data"), help="puller output directory (--source files)")
    parser.add_argument("--hours", type=float, default=24.0, help="history to score (default 24)")
    parser.add_argument("--window-minutes", type=int, default=15)
    parser.add_argument("--k", type=int, default=4, help="K-means clusters (final k is still OPEN)")
    parser.add_argument("--threshold", type=float, default=2.0, help="flag windows scoring at least this")
    parser.add_argument("--min-cluster-share", type=float, default=0.05)
    parser.add_argument("--seed", type=int, default=641)
    parser.add_argument("--dry-run", action="store_true", help="print results without writing to MySQL")
    args = parser.parse_args(argv)

    end = pd.Timestamp.now(tz="UTC").floor(f"{args.window_minutes}min")  # complete windows only
    start = end - pd.Timedelta(hours=args.hours)
    engine = mysql_engine()
    if args.source == "files":
        registry = json.loads((args.data / "metadata" / "markets.json").read_text(encoding="utf-8"))
        markets = {m["market_id"]: m for m in registry["markets"]}
        # The loader moves published files from ready/ to processed/; read both.
        record_dirs = [args.data / "outbox" / "ready", args.data / "outbox" / "processed"]
        trades = [t for d in record_dirs for t in load_records(d, "trades", markets)]
    else:
        markets = load_markets_mysql(engine)
        trades = load_trades_cassandra(markets, start)
    if not trades:
        print("no valid trades found; run the puller's backfill or collect first", file=sys.stderr)
        return 1

    w = window_features(trades, markets, start, end, args.window_minutes)

    active = w[w["trade_count"] > 0].groupby("market_id").size()
    keep = set(active[active >= MIN_ACTIVE_WINDOWS].index)
    for market_id in sorted(set(markets) - keep):
        print(f"skipping market {market_id}: fewer than {MIN_ACTIVE_WINDOWS} windows with trades "
              f"({int(active.get(market_id, 0))})", file=sys.stderr)
    w = w[w["market_id"].isin(keep)].copy()
    if w.empty:
        print("no market has enough activity to score", file=sys.stderr)
        return 1

    w["log_volume"] = np.log1p(w["volume"])
    w["log_trade_count"] = np.log1p(w["trade_count"])
    w["z_log_volume"] = zscore_within_market(w, "log_volume")
    w["z_log_trade_count"] = zscore_within_market(w, "log_trade_count")
    w["z_unique_wallets"] = zscore_within_market(w, "unique_wallets")
    w["z_price_volatility"] = zscore_within_market(w, "price_volatility")
    w["z_abs_price_change"] = zscore_within_market(w, "abs_price_change")
    shares = score(w, args.k, args.seed, args.min_cluster_share)
    flagged = w[w["anomaly_score"] >= args.threshold].sort_values("anomaly_score", ascending=False)

    print(f"scored {len(w)} windows ({args.window_minutes} min) across {len(keep)} markets, "
          f"{start:%Y-%m-%d %H:%M} to {end:%Y-%m-%d %H:%M} UTC; k={args.k}, "
          f"cluster shares {np.round(shares, 3).tolist()}")
    print(f"flagged {len(flagged)} windows with score >= {args.threshold}:")
    for r in flagged.head(15).itertuples():
        print(f"  {r.anomaly_score:5.2f}  {r.window_start:%m-%d %H:%M}Z  trades={int(r.trade_count):4d}  "
              f"vol=${r.volume:>10,.0f}  zvol={r.z_log_volume:5.2f}  {markets[r.market_id]['question'][:55]}")

    if args.dry_run:
        return 0
    if args.source == "files":
        odds = latest_odds([s for d in record_dirs for s in load_records(d, "snapshots", markets)])
        write_mysql(engine, {m: markets[m] for m in keep}, odds, flagged, keep)
    else:
        write_mysql(engine, None, {}, flagged, keep)
    print(f"wrote {len(flagged)} flagged windows for {len(keep)} markets to MySQL")
    return 0


if __name__ == "__main__":
    sys.exit(main())
