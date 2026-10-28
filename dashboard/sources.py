"""Read-only probes into Kafka and Cassandra for the end-to-end trace.

The dashboard's main data source is MySQL. These helpers exist for Person 4's
integration task: proving a message travelled Kafka -> Cassandra -> Spark ->
MySQL. Every function returns a result object instead of raising, so a service
that is down shows up as a red row on the health page, not a crashed app.
"""

from __future__ import annotations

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
