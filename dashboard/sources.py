"""Read-only probes into Kafka and Cassandra for the end-to-end trace.

The dashboard's main data source is MySQL. These helpers exist for Person 4's
integration task: proving a message travelled Kafka -> Cassandra -> Spark ->
MySQL. Every function returns a result object instead of raising, so a service
that is down shows up as a red row on the health page, not a crashed app.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime

import pandas as pd

from config import Settings


@dataclass
class Probe:
    ok: bool
    summary: str
    detail: dict = field(default_factory=dict)
    reachable: bool = True  # False = service not running / not built yet, not a misconfiguration


# ---------------------------------------------------------------------------
# Puller files (stage 0: the JSONL outbox the loader publishes from)
# ---------------------------------------------------------------------------
def probe_files(settings: Settings) -> Probe:
    outbox = settings.data_path / "outbox"
    if not outbox.is_dir():
        return Probe(False, f"`{outbox}` not found; is the puller running?", reachable=False)
    ready = len(list((outbox / "ready").glob("*.jsonl")))
    processed = len(list((outbox / "processed").glob("*.jsonl")))
    detail = {"outbox": str(outbox), "ready": ready, "processed": processed}
    if ready + processed == 0:
        return Probe(False, "no puller files yet", detail)
    return Probe(True, f"{processed:,} files published to Kafka, {ready:,} waiting", detail)


# ---------------------------------------------------------------------------
# Kafka
# ---------------------------------------------------------------------------
def probe_kafka(settings: Settings, timeout_s: float = 5.0) -> Probe:
    try:
        from kafka import KafkaConsumer, TopicPartition
    except ImportError:
        return Probe(False, "kafka-python not installed")

    ms = int(timeout_s * 1000)
    wanted = {
        "consumer_timeout_ms": ms,
        "api_version_auto_timeout_ms": ms,  # kafka-python 2.x name
        "bootstrap_timeout_ms": ms,         # kafka-python 3.x name
    }
    # Only pass options this kafka-python version knows; unknown ones raise.
    opts = {k: v for k, v in wanted.items() if k in KafkaConsumer.DEFAULT_CONFIG}
    try:
        consumer = KafkaConsumer(
            bootstrap_servers=settings.kafka_bootstrap.split(","),
            enable_auto_commit=False,
            **opts,
        )
    except Exception as exc:  # NoBrokersAvailable, DNS errors ...
        return Probe(False, f"cannot reach {settings.kafka_bootstrap}: {exc}", reachable=False)

    try:
        topics = sorted(t for t in consumer.topics() if not t.startswith("__"))
        detail: dict = {"topics": topics}
        if settings.kafka_topic not in topics:
            return Probe(False, f"topic `{settings.kafka_topic}` does not exist yet", detail)
        parts = [TopicPartition(settings.kafka_topic, p)
                 for p in sorted(consumer.partitions_for_topic(settings.kafka_topic) or [])]
        begin = consumer.beginning_offsets(parts)
        end = consumer.end_offsets(parts)
        retained = sum(end[p] - begin[p] for p in parts)
        detail.update(partitions=len(parts), retained_messages=retained,
                      end_offset=sum(end.values()))
        return Probe(True, f"`{settings.kafka_topic}`: {retained:,} messages retained "
                           f"across {len(parts)} partition(s)", detail)
    except Exception as exc:
        # Most common cause: KAFKA_CFG_ADVERTISED_LISTENERS=localhost:9092, which
        # works from the VM shell but not from another container. See README.
        return Probe(False, f"connected but metadata failed: {exc}")
    finally:
        consumer.close()


def probe_consumer_lag(settings: Settings, timeout_s: float = 5.0) -> Probe:
    """Committed offsets of the sink consumer group vs the topics' end offsets."""
    try:
        from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition
    except ImportError:
        return Probe(False, "kafka-python not installed")

    ms = int(timeout_s * 1000)
    servers = settings.kafka_bootstrap.split(",")
    group = settings.kafka_consumer_group
    admin = consumer = None
    try:
        admin = KafkaAdminClient(bootstrap_servers=servers, request_timeout_ms=ms,
                                 **{k: ms for k in ("bootstrap_timeout_ms",) if k in KafkaAdminClient.DEFAULT_CONFIG})
        consumer = KafkaConsumer(bootstrap_servers=servers, enable_auto_commit=False,
                                 **{k: ms for k in ("bootstrap_timeout_ms",) if k in KafkaConsumer.DEFAULT_CONFIG})
    except Exception as exc:
        for c in (admin, consumer):
            if c is not None:
                c.close()
        return Probe(False, f"cannot reach {settings.kafka_bootstrap}: {exc}", reachable=False)

    try:
        committed = admin.list_group_offsets({group: None}).get(group, {}) or {}
        detail: dict = {"group": group, "topics": {}}
        if not committed:
            return Probe(False, f"group `{group}` has no committed offsets yet (is the consumer running?)", detail)
        parts = []
        for topic in settings.kafka_topics:
            parts += [TopicPartition(topic, p) for p in sorted(consumer.partitions_for_topic(topic) or [])]
        end = consumer.end_offsets(parts) if parts else {}
        total = 0
        for tp in parts:
            meta = committed.get(tp)
            done = meta.offset if meta is not None and meta.offset is not None and meta.offset >= 0 else 0
            lag = max(0, end.get(tp, 0) - done)
            t = detail["topics"].setdefault(tp.topic, {"lag": 0, "committed": 0, "end": 0})
            t["lag"] += lag
            t["committed"] += done
            t["end"] += end.get(tp, 0)
            total += lag
        detail["total_lag"] = total
        per_topic = ", ".join(f"{t}: {v['lag']:,}" for t, v in detail["topics"].items())
        return Probe(total < 1000, f"lag {total:,} messages ({per_topic})", detail)
    except Exception as exc:
        return Probe(False, f"connected but offset lookup failed: {exc}")
    finally:
        admin.close()
        consumer.close()


# ---------------------------------------------------------------------------
# Spark model runs (stage 4), judged from the model_runs rows the page already loaded
# ---------------------------------------------------------------------------
def model_run_status(runs: pd.DataFrame, interval_minutes: int, now: datetime | None = None) -> Probe:
    """OK when the newest *succeeded* run is younger than 2 x the scheduler interval.

    `runs` is db.fetch_model_runs() output (newest first). Empty or missing -> reachable=False,
    which the page shows as "⚪ no runs yet"."""
    if runs is None or runs.empty:
        return Probe(False, "no runs yet", reachable=False)
    now_ts = pd.Timestamp(now or datetime.now().astimezone()).tz_convert("UTC")
    last = runs.iloc[0]

    def age(ts) -> str:
        mins = (now_ts - ts).total_seconds() / 60
        return f"{mins:.0f} min ago" if mins < 90 else f"{mins / 60:.1f} h ago"

    summary = f"last run {last['status']} ({last['engine']}), {age(last['started_at'])}"
    ok_runs = runs[runs["status"] == "succeeded"]
    detail = {"last_run_id": last["run_id"], "last_status": last["status"], "interval_minutes": interval_minutes}
    if ok_runs.empty:
        return Probe(False, summary + "; no succeeded run yet", detail)
    last_ok = ok_runs.iloc[0]["started_at"]
    fresh = (now_ts - last_ok).total_seconds() < 2 * interval_minutes * 60
    if last["status"] != "succeeded":
        summary += f"; last success {age(last_ok)}"
    detail["last_success"] = str(last_ok)
    return Probe(bool(fresh), summary, detail)


# ---------------------------------------------------------------------------
# Hadoop REST probes (opt-in `hadoop` profile). stdlib urllib only.
# ---------------------------------------------------------------------------
HADOOP_ABSENT = "not running (opt-in `hadoop` profile)"
HDFS_DIRS = ("raw", "features", "models")


def _get_json(url: str, timeout_s: float) -> dict:
    with urllib.request.urlopen(url, timeout=timeout_s) as resp:  # noqa: S310 (fixed internal URLs)
        return json.loads(resp.read().decode("utf-8"))


def _unreachable(exc: Exception) -> bool:
    """Connection refused, DNS failure or timeout: the service isn't there."""
    if isinstance(exc, urllib.error.HTTPError):
        return False  # it answered, just not with 200
    return isinstance(exc, (urllib.error.URLError, OSError, TimeoutError))


def probe_hdfs(settings: Settings, timeout_s: float = 3.0) -> Probe:
    base = settings.webhdfs_url.rstrip("/")
    try:
        jmx = _get_json(f"{base}/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState", timeout_s)
    except Exception as exc:
        if _unreachable(exc):
            return Probe(False, HADOOP_ABSENT, {"url": base}, reachable=False)
        return Probe(False, f"NameNode JMX failed: {exc}", {"url": base})

    bean = (jmx.get("beans") or [{}])[0]
    used, total = bean.get("CapacityUsed", 0), bean.get("CapacityTotal", 0)
    live = int(bean.get("NumLiveDataNodes", 0) or 0)
    detail: dict = {"url": base, "live_datanodes": live, "files_total": bean.get("FilesTotal"),
                    "capacity_used_bytes": used, "capacity_total_bytes": total}
    try:
        listing = _get_json(f"{base}/webhdfs/v1/polymarket?op=LISTSTATUS&user.name=root", timeout_s)
        names = {f.get("pathSuffix") for f in listing.get("FileStatuses", {}).get("FileStatus", [])}
    except Exception:
        names = set()  # /polymarket missing gives HTTP 404
    present = [d for d in HDFS_DIRS if d in names]
    missing = [d for d in HDFS_DIRS if d not in names]
    detail.update(dirs_present=present, dirs_missing=missing)
    gb = lambda b: f"{(b or 0) / 1e9:.1f} GB"  # noqa: E731
    summary = f"{live} live DataNode(s), {gb(used)} of {gb(total)} used, {detail['files_total'] or 0} files"
    summary += f"; /polymarket missing {', '.join(missing)}" if missing else "; /polymarket/{raw,features,models} present"
    return Probe(live >= 1 and not missing, summary, detail)


def probe_yarn(settings: Settings, timeout_s: float = 3.0) -> Probe:
    base = settings.yarn_rm_url.rstrip("/")
    try:
        metrics = _get_json(f"{base}/ws/v1/cluster/metrics", timeout_s).get("clusterMetrics", {})
    except Exception as exc:
        if _unreachable(exc):
            return Probe(False, HADOOP_ABSENT, {"url": base}, reachable=False)
        return Probe(False, f"ResourceManager metrics failed: {exc}", {"url": base})

    active = int(metrics.get("activeNodes", 0) or 0)
    avail_mb = int(metrics.get("availableMB", 0) or 0)
    apps: list[dict] = []
    try:
        data = _get_json(f"{base}/ws/v1/cluster/apps?applicationTypes=SPARK&limit=5", timeout_s)
        for a in ((data.get("apps") or {}).get("app") or [])[:5]:
            apps.append({"id": a.get("id"), "name": a.get("name"), "state": a.get("state"),
                         "finalStatus": a.get("finalStatus"),
                         "elapsed_s": round((a.get("elapsedTime") or 0) / 1000, 1)})
    except Exception:
        pass
    detail = {"url": base, "active_nodes": active, "available_mb": avail_mb, "spark_apps": apps}
    summary = f"{active} active node(s), {avail_mb:,} MB free, {len(apps)} recent Spark app(s)"
    return Probe(active >= 1, summary, detail)


# ---------------------------------------------------------------------------
# Cassandra
# ---------------------------------------------------------------------------
def _cassandra_session(settings: Settings, timeout_s: float):
    from cassandra.cluster import Cluster

    cluster = Cluster(
        [settings.cassandra_host],
        port=settings.cassandra_port,
        connect_timeout=timeout_s,
        control_connection_timeout=timeout_s,
    )
    return cluster, cluster.connect()


def probe_cassandra(settings: Settings, timeout_s: float = 5.0) -> Probe:
    try:
        import cassandra  # noqa: F401
    except ImportError:
        return Probe(False, "cassandra-driver not installed")

    try:
        cluster, _session = _cassandra_session(settings, timeout_s)
    except Exception as exc:
        return Probe(False, f"cannot reach {settings.cassandra_host}:{settings.cassandra_port}: {exc}",
                     reachable=False)

    try:
        ks = cluster.metadata.keyspaces
        user_ks = sorted(k for k in ks if not k.startswith("system"))
        detail: dict = {"keyspaces": user_ks}
        if settings.cassandra_keyspace not in ks:
            return Probe(False, f"keyspace `{settings.cassandra_keyspace}` not created yet", detail)
        tables = sorted(ks[settings.cassandra_keyspace].tables)
        detail["tables"] = tables
        if settings.cassandra_table not in tables:
            return Probe(False, f"table `{settings.cassandra_keyspace}.{settings.cassandra_table}` "
                                f"not found (tables: {tables or 'none'})", detail)
        t = ks[settings.cassandra_keyspace].tables[settings.cassandra_table]
        detail["partition_key"] = [c.name for c in t.partition_key]
        detail["clustering_key"] = [c.name for c in t.clustering_key]
        try:
            # Full scan, fine at prototype scale (tens of thousands of rows).
            rows = _session.execute(f"SELECT COUNT(*) FROM {settings.cassandra_keyspace}."
                                    f"{settings.cassandra_table}", timeout=timeout_s * 2).one()[0]
            detail["rows"] = rows
            count = f"{rows:,} trades in "
        except Exception:
            count = ""
        return Probe(True, f"{count}`{settings.cassandra_keyspace}.{settings.cassandra_table}` "
                           f"(partition key: {', '.join(detail['partition_key'])})", detail)
    finally:
        cluster.shutdown()


def trades_for_window(
    settings: Settings,
    market_id: str,
    start: datetime,
    end: datetime | None,
    limit: int = 500,
    timeout_s: float = 5.0,
) -> tuple[pd.DataFrame | None, str]:
    """Raw trades from Cassandra for one market inside one flagged window.

    Uses the table's own metadata to find the partition key (market id) and the
    first clustering column (timestamp), matching the build plan's model:
    PRIMARY KEY ((market_id), ts). Returns (frame, message).
    """
    try:
        cluster, session = _cassandra_session(settings, timeout_s)
    except Exception as exc:
        return None, f"Cassandra unreachable: {exc}"

    try:
        ks = cluster.metadata.keyspaces.get(settings.cassandra_keyspace)
        table = ks.tables.get(settings.cassandra_table) if ks else None
        if table is None:
            return None, f"`{settings.cassandra_keyspace}.{settings.cassandra_table}` does not exist yet."
        if len(table.partition_key) != 1 or not table.clustering_key:
            return None, ("Trace expects PRIMARY KEY ((market_id), <timestamp>); found partition key "
                          f"{[c.name for c in table.partition_key]}, clustering "
                          f"{[c.name for c in table.clustering_key]}.")
        pk = table.partition_key[0]
        ts = table.clustering_key[0]

        key_value: object = market_id
        if pk.cql_type in ("int", "bigint", "varint"):
            key_value = int(market_id)

        cql = (f'SELECT * FROM "{settings.cassandra_keyspace}"."{settings.cassandra_table}" '
               f'WHERE "{pk.name}" = %s AND "{ts.name}" >= %s')
        params: list = [key_value, start.replace(tzinfo=None)]
        if end is not None:
            cql += f' AND "{ts.name}" < %s'
            params.append(end.replace(tzinfo=None))
        cql += f" LIMIT {int(limit)}"

        rows = list(session.execute(cql, params, timeout=timeout_s))
        df = pd.DataFrame(rows)
        return df, f"{len(df)} raw trade(s) in Cassandra for this window."
    except Exception as exc:
        return None, f"Cassandra query failed: {exc}"
    finally:
        cluster.shutdown()
