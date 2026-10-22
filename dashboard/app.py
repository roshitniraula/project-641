import json
import os
from pathlib import Path

import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text

st.set_page_config(page_title="Polymarket Market Surveillance", layout="wide")

DB_USER = os.getenv("MYSQL_USER", "app")
DB_PASSWORD = os.getenv("MYSQL_PASSWORD", "apppass")
DB_HOST = os.getenv("MYSQL_HOST", "127.0.0.1")
DB_PORT = os.getenv("MYSQL_PORT", "3306")
DB_NAME = os.getenv("MYSQL_DATABASE", "polymarket")
CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "localhost")
CASSANDRA_PORT = int(os.getenv("CASSANDRA_PORT", "9042"))
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "polymarket")
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPICS = [os.getenv("KAFKA_TOPIC_TRADES", "polymarket-trades"),
                os.getenv("KAFKA_TOPIC_SNAPSHOTS", "polymarket-snapshots"),
                os.getenv("KAFKA_TOPIC_MARKETS", "polymarket-markets")]
DATA_DIR = Path(os.getenv("DATA_DIR", "data"))

@st.cache_resource
def get_engine():
    connection_url = f"mysql+pymysql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
    return create_engine(connection_url, pool_recycle=3600)

@st.cache_resource
def get_cassandra():
    from cassandra.cluster import Cluster
    return Cluster([CASSANDRA_HOST], port=CASSANDRA_PORT, connect_timeout=3).connect(CASSANDRA_KEYSPACE)

def read_mysql(sql, **params):
    with get_engine().connect() as conn:
        return pd.read_sql(text(sql), conn, params=params)

@st.cache_data(ttl=10)
def fetch_flagged_windows(min_score: float):
    return read_mysql("""
        SELECT
            m.market_id,
            m.question,
            m.category,
            m.current_odds,
            f.window_start,
            f.window_end,
            f.anomaly_score,
            f.trade_count,
            f.volume,
            f.z_score_volume,
            f.features,
            m.rules_text
        FROM flagged_windows f
        INNER JOIN markets m ON f.market_id = m.market_id
        WHERE f.anomaly_score >= :min_score
        ORDER BY f.anomaly_score DESC;
    """, min_score=min_score)

@st.cache_data(ttl=10)
def fetch_markets():
    return read_mysql("""
        SELECT market_id, question, category, status, current_odds, best_bid, best_ask,
               odds_updated_at, resolution_date, event_title, tags, rules_text
        FROM markets ORDER BY question;
    """)

@st.cache_data(ttl=10)
def fetch_mysql_counts():
    return read_mysql("""
        SELECT (SELECT COUNT(*) FROM markets) AS markets,
               (SELECT COUNT(*) FROM flagged_windows) AS flagged_windows,
               (SELECT MAX(created_at) FROM flagged_windows) AS last_scored,
               (SELECT MAX(odds_updated_at) FROM markets) AS last_odds;
    """).iloc[0]

@st.cache_data(ttl=10)
def fetch_kafka_offsets():
    """Messages ever published to each topic (sum of end offsets over its partitions)."""
    from kafka import KafkaConsumer
    from kafka.structs import TopicPartition
    consumer = KafkaConsumer(bootstrap_servers=KAFKA_SERVERS.split(","), request_timeout_ms=5000)
    try:
        counts = {}
        for topic in KAFKA_TOPICS:
            partitions = [TopicPartition(topic, p) for p in consumer.partitions_for_topic(topic) or []]
            counts[topic] = sum(consumer.end_offsets(partitions).values()) if partitions else 0
        return counts
    finally:
        consumer.close()

@st.cache_data(ttl=10)
def fetch_cassandra_counts(market_ids):
    """Rows and newest timestamp per market: one partition read each, which is what the tables are keyed for."""
    session = get_cassandra()
    rows = []
    for market_id in market_ids:
        t = session.execute("SELECT COUNT(*) AS n, MAX(traded_at) AS latest FROM trades_by_market WHERE market_id = %s",
                            (market_id,)).one()
        s = session.execute("SELECT COUNT(*) AS n, MAX(collected_at) AS latest FROM snapshots_by_market "
                            "WHERE market_id = %s", (market_id,)).one()
        rows.append({"market_id": market_id, "trades": t.n, "last_trade": t.latest,
                     "snapshots": s.n, "last_snapshot": s.latest})
    return pd.DataFrame(rows)

@st.cache_data(ttl=10)
def fetch_recent_trades(market_id: str, limit: int = 50):
    rows = get_cassandra().execute(
        "SELECT traded_at, side, outcome, price, size, proxy_wallet, transaction_hash, record_id "
        "FROM trades_by_market WHERE market_id = %s LIMIT %s", (market_id, limit))
    df = pd.DataFrame(list(rows))
    if not df.empty:
        df[["price", "size"]] = df[["price", "size"]].astype(float)
        df["notional"] = df["price"] * df["size"]
    return df

def file_counts():
    outbox = DATA_DIR / "outbox"
    ready = list((outbox / "ready").glob("*.jsonl"))
    processed = list((outbox / "processed").glob("*.jsonl"))
    newest = max((p.stat().st_mtime for p in ready + processed), default=None)
    return len(ready), len(processed), pd.to_datetime(newest, unit="s", utc=True) if newest else None

def stage_unavailable(name, err):
    st.warning(f"{name} is not reachable: {err}")

st.title("🔎 Polymarket Market Surveillance")
st.caption("Statistically unusual 15-minute trading windows, flagged for human review. "
           "A flag means \"worth a closer look\", not evidence of manipulation.")

col_filter, col_refresh = st.columns([4, 1])
with col_filter:
    score_threshold = st.slider("Anomaly Score Threshold", 0.0, 10.0, 2.0, 0.1)
with col_refresh:
    st.write("")
    if st.button("Refresh", width="stretch"):
        st.cache_data.clear()

tab_flagged, tab_pipeline, tab_trades, tab_markets = st.tabs(
    ["Flagged windows", "Pipeline", "Live trades", "Markets & rules"])

with tab_flagged:
    try:
        df = fetch_flagged_windows(score_threshold)

        if df.empty:
            st.info("No flagged windows found exceeding the current anomaly threshold.")
        else:
            m1, m2, m3 = st.columns(3)
            m1.metric("Flagged Windows", len(df))
            m2.metric("Peak Anomaly Score", f"{df['anomaly_score'].max():.2f}")
            m3.metric("Aggregate Flagged Volume", f"${df['volume'].astype(float).sum():,.2f}")

            display_cols = [
                "anomaly_score",
                "question",
                "category",
                "current_odds",
                "window_start",
                "window_end",
                "trade_count",
                "volume",
                "z_score_volume"
            ]
            table = df[display_cols].astype({"current_odds": float, "volume": float})

            st.dataframe(
                table.style.format({
                    "anomaly_score": "{:.2f}",
                    "current_odds": "{:.2%}",
                    "volume": "${:,.2f}",
                    "z_score_volume": "{:.2f}"
                }, na_rep="—"),
                width="stretch"
            )

            st.divider()
            st.subheader("Why was this window flagged?")
            labels = [f"{r.anomaly_score:.2f} · {r.window_start:%m-%d %H:%M} UTC · {r.question}"
                      for r in df.itertuples()]
            choice = st.selectbox("Flagged window", range(len(df)), format_func=lambda i: labels[i])
            row = df.iloc[choice]
            features = json.loads(row["features"]) if row["features"] else {}
            left, right = st.columns(2)
            with left:
                st.markdown("**Model features** (z-scores are against this market's own baseline)")
                st.dataframe(pd.DataFrame(features.items(), columns=["feature", "value"]),
                             hide_index=True, width="stretch")
            with right:
                st.markdown("**Market rules & resolution criteria**")
                st.text_area("Rules text", row["rules_text"] or "", height=240, label_visibility="collapsed")
            st.caption("Trace it: open **Live trades** for this market and look around the window's start time.")

    except Exception as err:
        st.error(f"Database connection error: {err}")
        st.caption("Verify that the MySQL container is active and the scorer has run.")

with tab_pipeline:
    st.markdown("Polymarket APIs → **puller** files → **Kafka** → **Cassandra** + **MySQL** → "
                "**K-means scorer** → this dashboard")
    files, kafka, cassandra, mysql = st.columns(4)

    ready, processed, newest = file_counts()
    files.metric("1 · Puller files waiting", ready)
    files.metric("Files published", processed)
    files.caption(f"Newest file: {newest:%Y-%m-%d %H:%M:%S} UTC" if newest is not None else "No files yet")

    try:
        offsets = fetch_kafka_offsets()
        for i, (topic, count) in enumerate(offsets.items()):
            kafka.metric(("2 · Kafka " if i == 0 else "") + topic, f"{count:,}")
    except Exception as err:
        with kafka:
            stage_unavailable("Kafka", err)

    try:
        markets = fetch_markets()
        counts = fetch_cassandra_counts(tuple(markets["market_id"]))
        cassandra.metric("3 · Cassandra trades", f"{counts['trades'].sum():,}" if not counts.empty else 0)
        cassandra.metric("Cassandra snapshots", f"{counts['snapshots'].sum():,}" if not counts.empty else 0)
    except Exception as err:
        counts = pd.DataFrame()
        with cassandra:
            stage_unavailable("Cassandra", err)

    try:
        totals = fetch_mysql_counts()
        mysql.metric("4 · MySQL markets", int(totals["markets"]))
        mysql.metric("Flagged windows (scorer)", int(totals["flagged_windows"]))
        mysql.caption(f"Last scored: {totals['last_scored']} UTC · last odds: {totals['last_odds']} UTC")
    except Exception as err:
        with mysql:
            stage_unavailable("MySQL", err)

    st.caption("Kafka counts every message ever published, replays included; Cassandra and MySQL keep each "
               "record once, keyed by record_id and market_id.")

    if not counts.empty:
        st.subheader("Raw event log per market (Cassandra)")
        per_market = counts.merge(markets[["market_id", "question", "category"]], on="market_id")
        st.dataframe(per_market[["question", "category", "trades", "last_trade", "snapshots", "last_snapshot"]]
                     .sort_values("trades", ascending=False), hide_index=True, width="stretch")

with tab_trades:
    try:
        markets = fetch_markets()
        if markets.empty:
            st.info("No markets in MySQL yet; is the consumer running?")
        else:
            questions = dict(zip(markets["market_id"], markets["question"]))
            market_id = st.selectbox("Market", list(questions), format_func=questions.get)
            trades = fetch_recent_trades(market_id)
            if trades.empty:
                st.info("No trades stored for this market yet.")
            else:
                st.caption("Newest 50 trades, read straight from Cassandra's `trades_by_market` partition.")
                st.dataframe(trades.style.format({"price": "{:.3f}", "size": "{:,.2f}", "notional": "${:,.2f}"}),
                             hide_index=True, width="stretch")
    except Exception as err:
        stage_unavailable("Cassandra", err)

with tab_markets:
    try:
        markets = fetch_markets()
        st.caption("Structured metadata (MySQL) alongside each market's free-text rules, the platform's "
                   "unstructured data.")
        for m in markets.itertuples():
            odds = f"{float(m.current_odds):.1%}" if pd.notna(m.current_odds) else "no valid quote"
            with st.expander(f"{m.question} · {m.category or 'uncategorised'} · YES {odds}"):
                tags = ", ".join(json.loads(m.tags)) if m.tags else "—"
                st.markdown(f"**Event:** {m.event_title or '—'}  \n**Tags:** {tags}  \n"
                            f"**Resolves:** {m.resolution_date or '—'} UTC  \n**Status:** {m.status}")
                st.text(m.rules_text or "No rules text.")
    except Exception as err:
        stage_unavailable("MySQL", err)
