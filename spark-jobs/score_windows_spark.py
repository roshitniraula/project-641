#!/usr/bin/env python3
"""Spark MLlib scorer: flag 15-minute market windows whose trading is statistically unusual.

A port of score_windows_local.py (the pandas reference) to PySpark DataFrames and
pyspark.ml. Run it through spark-jobs/submit.sh, never with plain python:

    docker compose run --rm spark-scorer --dry-run
    docker compose run --rm spark-scorer --end 2026-10-22T21:00 --hours 24

Reads valid trades from Cassandra trades_by_market and markets from MySQL (JDBC),
builds a full markets x windows grid, z-scores every feature within its market,
clusters the windows with K-means (k by the elbow rule unless --k is given) and
scores each window by its distance to the nearest large cluster. A flag means
"statistically unusual, worth a closer look", never manipulation.

Rules that keep it runnable on YARN (CONTRACTS §6): Python 3.8 syntax, and no
Python UDFs, pandas_udf or RDD lambdas; executors only run JVM code.
"""

import argparse
import json
import os
import sys
import traceback
import uuid
from datetime import datetime, timedelta, timezone

from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from sqlalchemy import text

from common import FEATURES, MIN_ACTIVE_WINDOWS, MIN_FLAG_TRADES, mysql_engine, write_mysql

EXIT_OK, EXIT_FAILED, EXIT_NOTHING = 0, 1, 2
ISO = "yyyy-MM-dd'T'HH:mm:ss'Z'"


class NothingToScore(Exception):
    pass


def parse_args(argv):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--hours", type=float, default=24.0, help="history to score (default 24)")
    p.add_argument("--window-minutes", type=int, default=15)
    p.add_argument("--threshold", type=float, default=2.0, help="flag windows scoring at least this")
    p.add_argument("--min-trades", type=int, default=MIN_FLAG_TRADES,
                   help="flag only windows with at least this many trades (default {}); "
                        "scoring is unchanged".format(MIN_FLAG_TRADES))
    p.add_argument("--min-cluster-share", type=float, default=0.05)
    p.add_argument("--seed", type=int, default=641)
    p.add_argument("--k", type=int, help="fixed k (k_source = fixed); omit to choose k by the elbow")
    p.add_argument("--k-min", type=int, default=2)
    p.add_argument("--k-max", type=int, default=8)
    p.add_argument("--end", help="end of the scored period, UTC, YYYY-MM-DDTHH:MM "
                                 "(default: now, floored to the window)")
    p.add_argument("--dry-run", action="store_true",
                   help="print results; write nothing to MySQL, MODEL_DIR or FEATURES_DIR")
    p.add_argument("--dump-json", help="write the parity file (CONTRACTS §6) to this path")
    return p.parse_args(argv)


def period(args):
    """[start, end) in UTC, tz-aware, with end floored to the window (complete windows only)."""
    if args.end:
        end = datetime.strptime(args.end, "%Y-%m-%dT%H:%M").replace(tzinfo=timezone.utc)
    else:
        end = datetime.now(timezone.utc)
    step = args.window_minutes * 60
    end = datetime.fromtimestamp(int(end.timestamp()) // step * step, timezone.utc)
    return end - timedelta(hours=args.hours), end


def naive_utc(dt):
    return dt.astimezone(timezone.utc).replace(tzinfo=None)


# --- reading -----------------------------------------------------------------------------------

def load_markets(spark):
    url = "jdbc:mysql://{}:{}/{}?useSSL=false&allowPublicKeyRetrieval=true".format(
        os.getenv("MYSQL_HOST", "mysql"), os.getenv("MYSQL_PORT", "3306"),
        os.getenv("MYSQL_DATABASE", "polymarket"))
    return (spark.read.format("jdbc")
            .option("url", url).option("driver", "com.mysql.cj.jdbc.Driver")
            .option("dbtable", "markets")
            .option("user", os.getenv("MYSQL_USER", "app"))
            .option("password", os.getenv("MYSQL_PASSWORD", "apppass"))
            .load().select("market_id", "question"))


def load_trades(spark, markets, start, end):
    """Valid trades in [start, end) for markets MySQL knows, shaped like the pandas scorer's."""
    raw = (spark.read.format("org.apache.spark.sql.cassandra")
           .options(keyspace=os.getenv("CASSANDRA_KEYSPACE", "polymarket"), table="trades_by_market")
           .load())
    # The pandas scorer works on whole seconds (source_timestamp_s); truncate the same way.
    ts = F.timestamp_seconds(F.unix_timestamp("traded_at"))
    # Filter on the stored column first so the connector can push the range down to Cassandra
    # instead of reading the whole table. Exact: start and end are whole seconds, and ts is
    # traded_at truncated to the second. The ts filter below stays as the definition.
    return (raw.where((F.col("traded_at") >= F.lit(start)) & (F.col("traded_at") < F.lit(end)))
            .where(F.col("valid"))
            .withColumn("ts", ts)
            .where((F.col("ts") >= F.lit(start)) & (F.col("ts") < F.lit(end)))
            .join(markets.select("market_id"), "market_id")
            .select("market_id", "record_id", "ts", "proxy_wallet",
                    F.lower(F.col("outcome")).alias("outcome"),
                    F.col("price").cast("double").alias("price"),
                    F.col("size").cast("double").alias("size")))


# --- features ----------------------------------------------------------------------------------

def window_features(spark, trades, markets, start, end, minutes):
    """One row per (market, window) in [start, end), including windows with no trades."""
    t = (trades
         .withColumn("notional", F.col("price") * F.col("size"))
         # A NO-token trade at p is a YES price of 1 - p; use YES prices for movement.
         .withColumn("yes_price", F.when(F.col("outcome") == "yes", F.col("price"))
                     .otherwise(1 - F.col("price")))
         .withColumn("window_start", F.window("ts", "{} minutes".format(minutes)).start))
    order = F.struct("ts", "record_id")  # record_id breaks ties within a second
    agg = t.groupBy("market_id", "window_start").agg(
        F.count(F.lit(1)).alias("trade_count"),
        F.sum("notional").alias("volume"),
        F.max("notional").alias("max_trade"),
        F.countDistinct("proxy_wallet").alias("unique_wallets"),
        F.stddev_samp("yes_price").alias("price_volatility"),
        F.min_by("yes_price", order).alias("first_price"),
        F.max_by("yes_price", order).alias("last_price"))

    last = end - timedelta(minutes=minutes)
    windows = spark.range(1).select(F.explode(F.sequence(
        F.lit(start), F.lit(last), F.expr("INTERVAL {} MINUTES".format(minutes)))).alias("window_start"))
    grid = markets.select("market_id").distinct().crossJoin(windows)

    w = grid.join(agg, ["market_id", "window_start"], "left")
    w = w.fillna(0, subset=["trade_count", "unique_wallets"]).fillna(0.0, subset=["volume", "max_trade"])
    return (w.withColumn("price_volatility", F.coalesce("price_volatility", F.lit(0.0)))
            .withColumn("abs_price_change",
                        F.coalesce(F.abs(F.col("last_price") - F.col("first_price")), F.lit(0.0)))
            .withColumn("largest_trade_share",
                        F.when(F.col("volume") > 0, F.col("max_trade") / F.col("volume")).otherwise(0.0))
            .withColumn("window_end", F.col("window_start") + F.expr("INTERVAL {} MINUTES".format(minutes)))
            .drop("first_price", "last_price"))


def keep_active(w):
    """Markets with at least MIN_ACTIVE_WINDOWS windows that have trades; logs the rest."""
    counts = {r["market_id"]: r["active"] for r in w.groupBy("market_id").agg(
        F.sum(F.when(F.col("trade_count") > 0, 1).otherwise(0)).alias("active")).collect()}
    keep = sorted(m for m, n in counts.items() if n >= MIN_ACTIVE_WINDOWS)
    for market_id in sorted(set(counts) - set(keep)):
        print("skipping market {}: fewer than {} windows with trades ({})".format(
            market_id, MIN_ACTIVE_WINDOWS, int(counts[market_id] or 0)), file=sys.stderr)
    return keep


def zscore_within_market(column):
    """(x - market mean) / market std (ddof 1); 0 where the std is 0 or undefined, as in pandas."""
    by_market = Window.partitionBy("market_id")
    sd = F.stddev_samp(column).over(by_market)
    z = (F.col(column) - F.avg(column).over(by_market)) / sd
    return F.when(sd.isNull() | (sd == 0), F.lit(0.0)).otherwise(z)


def add_features(w):
    w = (w.withColumn("log_volume", F.log1p("volume"))
         .withColumn("log_trade_count", F.log1p("trade_count")))
    for source, name in [("log_volume", "z_log_volume"), ("log_trade_count", "z_log_trade_count"),
                         ("unique_wallets", "z_unique_wallets"), ("price_volatility", "z_price_volatility"),
                         ("abs_price_change", "z_abs_price_change")]:
        w = w.withColumn(name, zscore_within_market(source))
    return w


def standardise(w):
    """Global standardisation of FEATURES (numpy std, ddof 0; 1 where 0) into s_* columns + a vector."""
    stats = w.agg(*([F.avg(f).alias("m_" + f) for f in FEATURES]
                    + [F.stddev_pop(f).alias("s_" + f) for f in FEATURES])).first()
    for f in FEATURES:
        sd = stats["s_" + f] or 0.0
        w = w.withColumn("s_" + f, (F.col(f) - F.lit(stats["m_" + f])) / F.lit(sd if sd > 0 else 1.0))
    return VectorAssembler(inputCols=["s_" + f for f in FEATURES], outputCol="x").transform(w)


# --- model -------------------------------------------------------------------------------------

def fit_kmeans(x, k, seed):
    return KMeans(k=k, seed=seed, maxIter=100, featuresCol="x", predictionCol="cluster").fit(x)


def elbow_k(costs):
    """Deterministic elbow: scale k and cost to 0..1, take the point farthest from the chord
    between the first and last points; ties go to the smaller k."""
    ks = [c["k"] for c in costs]
    ys = [c["cost"] for c in costs]
    if len(ks) < 3:
        return ks[0]
    k_lo, k_hi, y_lo, y_hi = min(ks), max(ks), min(ys), max(ys)
    if y_hi == y_lo:
        return ks[0]
    pts = [((k - k_lo) / float(k_hi - k_lo), (y - y_lo) / (y_hi - y_lo)) for k, y in zip(ks, ys)]
    (x0, y0), (x1, y1) = pts[0], pts[-1]
    norm = ((x1 - x0) ** 2 + (y1 - y0) ** 2) ** 0.5
    best_k, best_d = ks[0], -1.0
    for k, (x, y) in zip(ks, pts):
        d = abs((x1 - x0) * (y0 - y) - (x0 - x) * (y1 - y0)) / norm
        if d > best_d:
            best_k, best_d = k, d
    return best_k


def score(x, args):
    """Fit K-means, then score each window by its distance to the nearest *large* cluster.

    Returns (scored DataFrame with cluster + anomaly_score, model, info dict).
    """
    models, costs = {}, None
    if args.k:
        k, k_source = args.k, "fixed"
        models[k] = fit_kmeans(x, k, args.seed)
    else:
        costs = []
        for k in range(args.k_min, args.k_max + 1):
            models[k] = fit_kmeans(x, k, args.seed)
            costs.append({"k": k, "cost": float(models[k].summary.trainingCost)})
        k, k_source = elbow_k(costs), "elbow"
        print("elbow costs: " + ", ".join("k={k} {cost:.1f}".format(**c) for c in costs))
    model = models[k]
    pred = model.transform(x)
    n = pred.count()
    counts = {r["cluster"]: r["count"] for r in pred.groupBy("cluster").count().collect()}
    shares = [counts.get(i, 0) / float(n) for i in range(k)]

    centers = [c for c, share in zip(model.clusterCenters(), shares) if share >= args.min_cluster_share]
    dists = [F.sqrt(sum((F.col("s_" + f) - F.lit(float(c[i]))) ** 2 for i, f in enumerate(FEATURES)))
             for c in centers]
    pred = pred.withColumn("dist", dists[0] if len(dists) == 1 else F.least(*dists))
    st = pred.agg(F.avg("dist").alias("m"), F.stddev_pop("dist").alias("s")).first()
    sd = st["s"] if st["s"] else 1.0
    pred = pred.withColumn("anomaly_score", (F.col("dist") - F.lit(st["m"])) / F.lit(sd))
    return pred, model, {"k": k, "k_source": k_source, "elbow": costs, "cluster_shares": shares}


# --- outputs -----------------------------------------------------------------------------------

def dump_json(path, scored, flagged):
    feats = scored.select("market_id", F.date_format("window_start", ISO).alias("window_start"), *FEATURES)
    doc = {
        "windows_scored": scored.count(),
        "flagged": [{"market_id": r["market_id"], "window_start": r["window_start"],
                     "anomaly_score": float(r["anomaly_score"])}
                    for r in flagged.select("market_id", F.date_format("window_start", ISO).alias("window_start"),
                                            "anomaly_score").collect()],
        "features": [r.asDict() for r in feats.collect()],
    }
    with open(path, "w") as fh:
        json.dump(doc, fh)
    print("wrote parity file {}".format(path))


def close_abandoned_runs(engine):
    """Mark `running` rows left by a run that was killed (OOM, docker kill) as failed.

    Every run goes through submit.sh, which holds data/locks/scorer.lock, so while this
    process runs no other run can be in progress: any `running` row is abandoned.
    """
    with engine.begin() as conn:
        n = conn.execute(text("""
            UPDATE model_runs SET status = 'failed', finished_at = :now,
                   error = 'abandoned: the process ended before the run finished'
            WHERE status = 'running'"""), {"now": naive_utc(datetime.now(timezone.utc))}).rowcount
    if n:
        print("marked {} abandoned running run(s) as failed".format(n), file=sys.stderr)


def insert_run(engine, run, args, start, end, engine_name):
    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO model_runs (run_id, started_at, status, engine, window_minutes, hours_scored,
                                    period_start, period_end, threshold)
            VALUES (:run_id, :started_at, 'running', :engine, :window_minutes, :hours, :start, :end, :threshold)"""),
            {"run_id": run, "started_at": naive_utc(datetime.now(timezone.utc)), "engine": engine_name,
             "window_minutes": args.window_minutes, "hours": args.hours,
             "start": naive_utc(start), "end": naive_utc(end), "threshold": args.threshold})


def finish_run(engine, run, **fields):
    fields["finished_at"] = naive_utc(datetime.now(timezone.utc))
    for key in ("elbow", "cluster_shares"):
        if key in fields and fields[key] is not None:
            fields[key] = json.dumps(fields[key])
    sets = ", ".join("{0} = :{0}".format(k) for k in sorted(fields))
    with engine.begin() as conn:
        conn.execute(text("UPDATE model_runs SET {} WHERE run_id = :run_id".format(sets)),
                     dict(fields, run_id=run))


def delete_run(engine, run):
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM model_runs WHERE run_id = :run_id"), {"run_id": run})


def print_top(flagged_pdf, questions, n=15):
    for r in flagged_pdf.head(n).itertuples():
        print("  {:5.2f}  {:%m-%d %H:%M}Z  trades={:4d}  vol=${:>10,.0f}  zvol={:5.2f}  {}".format(
            r.anomaly_score, r.window_start, int(r.trade_count), r.volume, r.z_log_volume,
            (questions.get(r.market_id) or "")[:55]))


# --- main --------------------------------------------------------------------------------------

def run_job(spark, args, run_id, start, end, engine_name, db):
    markets = load_markets(spark).cache()
    trades = load_trades(spark, markets, start, end)
    if trades.limit(1).count() == 0:
        raise NothingToScore("no valid trades between {:%Y-%m-%d %H:%M} and {:%Y-%m-%d %H:%M} UTC".format(start, end))

    w = window_features(spark, trades, markets, start, end, args.window_minutes).cache()
    keep = keep_active(w)
    if not keep:
        raise NothingToScore("no market has enough activity to score")
    w = add_features(w.where(F.col("market_id").isin(keep)))
    x = standardise(w).cache()

    scored, model, info = score(x, args)
    scored = scored.drop("x").cache()
    n_windows = scored.count()
    flagged = (scored.where((F.col("anomaly_score") >= args.threshold) & (F.col("trade_count") >= args.min_trades))
               .orderBy(F.desc("anomaly_score")))

    flagged_pdf = flagged.toPandas()
    for col in ("window_start", "window_end"):
        flagged_pdf[col] = flagged_pdf[col].dt.tz_localize("UTC")
    questions = {r["market_id"]: r["question"] for r in markets.collect()}
    print("scored {} windows ({} min) across {} markets, {:%Y-%m-%d %H:%M} to {:%Y-%m-%d %H:%M} UTC; "
          "k={} ({}), cluster shares {}".format(
              n_windows, args.window_minutes, len(keep), start, end, info["k"], info["k_source"],
              [round(s, 3) for s in info["cluster_shares"]]))
    print("flagged {} windows with score >= {} and >= {} trades:".format(
        len(flagged_pdf), args.threshold, args.min_trades))
    print_top(flagged_pdf, questions)

    if args.dump_json:
        dump_json(args.dump_json, scored, flagged)
    if args.dry_run:
        print("dry run {}: engine={} k={} windows={} flagged={} (nothing written)".format(
            run_id, engine_name, info["k"], n_windows, len(flagged_pdf)))
        return

    model_path = "{}/{}".format(os.getenv("MODEL_DIR", "file:///app/data/models").rstrip("/"), run_id)
    features_path = "{}/{}".format(os.getenv("FEATURES_DIR", "file:///app/data/features").rstrip("/"), run_id)
    model.write().overwrite().save(model_path)
    (scored.drop(*["s_" + f for f in FEATURES]).drop("dist")
     .write.mode("overwrite").parquet(features_path))
    write_mysql(db, None, {}, flagged_pdf, keep, naive_utc(start), naive_utc(end), run_id=run_id)
    finish_run(db, run_id, status="succeeded", spark_app_id=spark.sparkContext.applicationId,
               k=info["k"], k_source=info["k_source"], elbow=info["elbow"],
               cluster_shares=info["cluster_shares"], markets_scored=len(keep),
               windows_scored=n_windows, windows_flagged=len(flagged_pdf),
               model_path=model_path, features_path=features_path)
    print("run {} succeeded: engine={} k={} windows={} flagged={}".format(
        run_id, engine_name, info["k"], n_windows, len(flagged_pdf)))


def main(argv=None):
    args = parse_args(argv)
    start, end = period(args)
    run_id = str(uuid.uuid4())
    spark = (SparkSession.builder.appName("polymarket-score-windows")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    engine_name = "spark-yarn" if spark.sparkContext.master.startswith("yarn") else "spark-local"
    db = mysql_engine()
    try:
        if not args.dry_run:
            close_abandoned_runs(db)
            insert_run(db, run_id, args, start, end, engine_name)
        try:
            run_job(spark, args, run_id, start, end, engine_name, db)
        except NothingToScore as exc:
            print(str(exc), file=sys.stderr)
            if not args.dry_run:
                delete_run(db, run_id)  # nothing to score: leave no trace (CONTRACTS §6)
            return EXIT_NOTHING
        except Exception as exc:
            traceback.print_exc()
            if not args.dry_run:
                finish_run(db, run_id, status="failed", error="{}: {}".format(type(exc).__name__, exc)[:4000],
                           spark_app_id=spark.sparkContext.applicationId)
            print("run {} failed: {}".format(run_id, exc))
            return EXIT_FAILED
        return EXIT_OK
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
