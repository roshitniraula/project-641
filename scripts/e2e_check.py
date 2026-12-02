"""End-to-end check: trace one real trade through every stage of the pipeline.

    docker compose run --rm --no-deps --entrypoint python dashboard scripts/e2e_check.py
    ... scripts/e2e_check.py --market-id 561229 --record-id trade:1b5c...   # a specific trade
    ... scripts/e2e_check.py --flagged    # a trade inside the highest-scoring flagged window (demo)

Prints one line per stage, PASS / FAIL / SKIP, with evidence:

  1 file       newest trades_*.jsonl in data/outbox/processed/, its first valid record
  2 kafka      polymarket-trades has messages; the sink consumer group's lag is 0 or falling
  3 cassandra  the trade's row in trades_by_market (by its full primary key)
  4 mysql      the market row, with its rules_text (the unstructured data)
  5 model run  the latest succeeded model_runs row that started after the trade
  6 flags      the 15-minute window holding the trade: flagged (with score) or not; both PASS
  7 hdfs       the trade's file under /polymarket/raw/dt=*/ if WebHDFS answers, else SKIP

Exit code 0 when no stage FAILs. Runs in the dashboard image (Python 3.11) and reuses
the dashboard's settings and probes, so it reads the same environment variables.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "dashboard"))

import sqlalchemy as sa  # noqa: E402

import db  # noqa: E402
import sources  # noqa: E402
from config import settings  # noqa: E402

WINDOW_MINUTES = 15
results: list[str] = []


def report(n: int, stage: str, status: str, evidence: str) -> None:
    line = f"{n} {stage:<10} {status:<4}  {evidence}"
    results.append(status)
    print(line, flush=True)


# --- 1. file -------------------------------------------------------------------------------
def find_trade(market_id: str | None, record_id: str | None,
               within: tuple[datetime, datetime] | None = None) -> tuple[dict, Path] | None:
    processed = settings.data_path / "outbox" / "processed"
    files = sorted(processed.glob("trades_*.jsonl"), key=lambda p: p.stat().st_mtime, reverse=True)
    for path in files:
        with path.open(encoding="utf-8") as fh:
            for line in fh:
                try:
                    r = json.loads(line)
                except ValueError:
                    continue
                if not r.get("valid") or r.get("record_type") != "trade":
                    continue
                if not (r.get("market_id") and r.get("record_id") and r.get("source_timestamp_s")):
                    continue
                if market_id and str(r["market_id"]) != market_id:
                    continue
                if record_id and r["record_id"] != record_id:
                    continue
                if within and not (within[0] <= traded_at(r) < within[1]):
                    continue
                return r, path
        if not (market_id or record_id or within):
            # Default: the newest file's first valid record only.
            return None
    return None


def traded_at(r: dict) -> datetime:
    raw = r.get("traded_at")
    if raw:
        return datetime.fromisoformat(raw.replace("Z", "+00:00")).astimezone(timezone.utc)
    return datetime.fromtimestamp(int(r["source_timestamp_s"]), tz=timezone.utc)


# --- 2. kafka --------------------------------------------------------------------------------
def check_kafka() -> None:
    kp = sources.probe_kafka(settings)
    if not kp.reachable:
        return report(2, "kafka", "FAIL", kp.summary)
    end = kp.detail.get("end_offset", 0)
    if not end:
        return report(2, "kafka", "FAIL", f"`{settings.kafka_topic}` end offsets are 0: {kp.summary}")
    first = sources.probe_consumer_lag(settings)
    if not first.reachable or "total_lag" not in first.detail:
        return report(2, "kafka", "FAIL", f"end offset {end:,}; consumer lag: {first.summary}")
    lag1 = first.detail["total_lag"]
    if lag1 == 0:
        return report(2, "kafka", "PASS", f"`{settings.kafka_topic}` end offset {end:,}; "
                                          f"`{settings.kafka_consumer_group}` lag 0")
    time.sleep(10)
    second = sources.probe_consumer_lag(settings)
    lag2 = second.detail.get("total_lag", lag1)
    status = "PASS" if lag2 == 0 or lag2 < lag1 else "FAIL"
    report(2, "kafka", status, f"`{settings.kafka_topic}` end offset {end:,}; "
                               f"`{settings.kafka_consumer_group}` lag {lag1:,} → {lag2:,} after 10 s")


# --- 3. cassandra ------------------------------------------------------------------------------
def check_cassandra(r: dict, ts: datetime) -> None:
    try:
        cluster, session = sources._cassandra_session(settings, 5.0)
    except Exception as exc:
        return report(3, "cassandra", "FAIL", f"cannot reach {settings.cassandra_host}: {exc}")
    try:
        row = session.execute(
            f"SELECT record_id FROM {settings.cassandra_keyspace}.{settings.cassandra_table} "
            "WHERE market_id=%s AND traded_at=%s AND record_id=%s",
            (str(r["market_id"]), ts.replace(tzinfo=None), r["record_id"]), timeout=10).one()
        if row:
            report(3, "cassandra", "PASS", f"{settings.cassandra_table} has {r['record_id']} "
                                           f"(market {r['market_id']}, {ts:%Y-%m-%d %H:%M:%S} UTC)")
        else:
            report(3, "cassandra", "FAIL", f"no row for {r['record_id']} yet; is the consumer running?")
    except Exception as exc:
        report(3, "cassandra", "FAIL", f"query failed: {exc}")
    finally:
        cluster.shutdown()


# --- 4-6. mysql ------------------------------------------------------------------------------------
def check_mysql(engine, r: dict, ts: datetime) -> None:
    mid = str(r["market_id"])
    # 4. markets row + unstructured rules text
    try:
        with engine.connect() as conn:
            m = conn.execute(sa.text("SELECT question, rules_text FROM markets WHERE market_id = :m"),
                             {"m": mid}).mappings().first()
        if not m:
            report(4, "mysql", "FAIL", f"no `markets` row for {mid}")
        elif not m["rules_text"]:
            report(4, "mysql", "FAIL", f"`markets` row for {mid} has no rules_text")
        else:
            report(4, "mysql", "PASS", f"\"{(m['question'] or '')[:60]}\"; rules_text "
                                       f"{len(m['rules_text']):,} chars")
    except Exception as exc:
        report(4, "mysql", "FAIL", f"markets query failed: {exc}")

    # 5. a succeeded scoring run that started after the trade
    try:
        runs = db.fetch_model_runs(engine, settings, limit=200)
        ok = runs[(runs["status"] == "succeeded") & (runs["started_at"] > ts)] if not runs.empty else runs
        if ok.empty:
            report(5, "model run", "SKIP", "no succeeded run since this trade yet; run one with "
                                           "`docker compose run --rm spark-scorer` (or wait for the scheduler)")
        else:
            run = ok.iloc[0]
            report(5, "model run", "PASS", f"{run['run_id']} {run['engine']} k={run['k']} "
                                           f"started {run['started_at']:%H:%M:%S} UTC, "
                                           f"{run['windows_flagged']} of {run['windows_scored']} windows flagged")
    except Exception as exc:
        report(5, "model run", "FAIL", f"model_runs query failed: {exc}")

    # 6. the window holding the trade
    start = ts.replace(second=0, microsecond=0) - timedelta(minutes=ts.minute % WINDOW_MINUTES)
    label = f"window {start:%Y-%m-%d %H:%M}–{start + timedelta(minutes=WINDOW_MINUTES):%H:%M} UTC"
    try:
        with engine.connect() as conn:
            hit = conn.execute(sa.text("SELECT anomaly_score FROM flagged_windows "
                                       "WHERE market_id = :m AND window_start = :s"),
                               {"m": mid, "s": start.replace(tzinfo=None)}).first()
        if hit:
            report(6, "flags", "PASS", f"{label} FLAGGED, score {float(hit[0]):.2f} (see Market drill-down)")
        else:
            report(6, "flags", "PASS", f"{label} not flagged (statistically ordinary, or not scored yet)")
    except Exception as exc:
        report(6, "flags", "FAIL", f"flagged_windows query failed: {exc}")


# --- 7. hdfs -----------------------------------------------------------------------------------------
def check_hdfs(path: Path) -> None:
    base = settings.webhdfs_url.rstrip("/")

    def ls(p: str) -> list[str]:
        url = f"{base}/webhdfs/v1{p}?op=LISTSTATUS&user.name=root"
        with urllib.request.urlopen(url, timeout=3) as resp:  # noqa: S310 (internal URL)
            data = json.loads(resp.read().decode())
        return [f["pathSuffix"] for f in data["FileStatuses"]["FileStatus"]]

    try:
        days = [d for d in ls("/polymarket/raw") if d.startswith("dt=")]
    except urllib.error.HTTPError as exc:
        return report(7, "hdfs", "FAIL", f"/polymarket/raw not listable: HTTP {exc.code}")
    except Exception:
        return report(7, "hdfs", "SKIP", f"WebHDFS not reachable at {base} (opt-in `hadoop` profile)")
    for d in sorted(days, reverse=True):
        try:
            if path.name in ls(f"/polymarket/raw/{d}"):
                return report(7, "hdfs", "PASS", f"/polymarket/raw/{d}/{path.name}")
        except Exception:
            continue
    report(7, "hdfs", "FAIL", f"{path.name} not under /polymarket/raw/dt=*/ ({len(days)} day dirs)")


def top_flagged_window(engine) -> tuple[str, datetime, datetime, float] | None:
    """(market_id, window_start, window_end, score) of the highest-scoring flagged window,
    preferring the period the latest succeeded scoring run covered (fresh trades)."""
    where, params = "market_id NOT LIKE 'dev-%'", {}
    runs = db.fetch_model_runs(engine, settings, limit=50)
    ok = runs[runs["status"] == "succeeded"] if not runs.empty else runs
    if not ok.empty and ok.iloc[0]["period_start"] is not None and str(ok.iloc[0]["period_start"]) != "NaT":
        where += " AND window_start >= :ps AND window_start < :pe"
        params = {"ps": ok.iloc[0]["period_start"].to_pydatetime().replace(tzinfo=None),
                  "pe": ok.iloc[0]["period_end"].to_pydatetime().replace(tzinfo=None)}
    with engine.connect() as conn:
        row = conn.execute(sa.text("SELECT market_id, window_start, window_end, anomaly_score FROM flagged_windows "
                                   f"WHERE {where} ORDER BY anomaly_score DESC LIMIT 1"), params).first()
    if not row:
        return None
    utc = lambda d: d.replace(tzinfo=timezone.utc)  # noqa: E731 (stored as naive UTC)
    return str(row[0]), utc(row[1]), utc(row[2]), float(row[3])


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--market-id", help="trace a trade from this market (newest file first)")
    ap.add_argument("--record-id", help="trace this exact trade, e.g. trade:1b5c108c...")
    ap.add_argument("--flagged", action="store_true",
                    help="trace a trade inside the highest-scoring flagged window (for the demo)")
    args = ap.parse_args()

    engine = db.make_engine(settings)
    within = None
    if args.flagged:
        top = top_flagged_window(engine)
        if not top:
            report(1, "file", "FAIL", "--flagged: no flagged windows in MySQL yet; run the scorer first")
            print("\nRESULT: FAIL (nothing to trace)")
            return 1
        args.market_id, start, end, score = top[0], top[1], top[2], top[3]
        within = (start, end)
        print(f"--flagged: market {args.market_id}, window {start:%Y-%m-%d %H:%M}–{end:%H:%M} UTC, "
              f"score {score:.2f}\n")

    found = find_trade(args.market_id, args.record_id, within)
    if not found:
        which = " matching " + " ".join(filter(None, [args.market_id, args.record_id])) \
            if (args.market_id or args.record_id) else ""
        report(1, "file", "FAIL", f"no valid trade record{which} in {settings.data_path / 'outbox/processed'}")
        print("\nRESULT: FAIL (nothing to trace)")
        return 1
    r, path = found
    ts = traded_at(r)
    age = datetime.now(timezone.utc) - ts
    report(1, "file", "PASS", f"{path.name}: {r['record_id']} market {r['market_id']} "
                              f"traded {ts:%Y-%m-%d %H:%M:%S} UTC ({age.total_seconds() / 3600:.1f} h ago)")

    check_kafka()
    check_cassandra(r, ts)
    check_mysql(engine, r, ts)
    check_hdfs(path)

    fails = results.count("FAIL")
    print(f"\nRESULT: {'PASS' if not fails else 'FAIL'} "
          f"({results.count('PASS')} pass, {fails} fail, {results.count('SKIP')} skip)")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
