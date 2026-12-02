"""Pipeline health: is every stage up, and what does the dashboard think the schema is?"""

import pandas as pd
import streamlit as st

import db
import sources
import state
from config import settings

st.title("Pipeline health")
st.caption("One row per stage of the pipeline. Use this before a demo, and when the overview looks empty.")


def badge(ok: bool, reachable: bool = True) -> str:
    if ok:
        return "🟢 OK"
    return "🔴 Problem" if reachable else "⚪ Not running"


@st.cache_data(ttl=15, show_spinner="Probing Kafka…")
def kafka_probe():
    return sources.probe_kafka(settings)


@st.cache_data(ttl=15, show_spinner="Probing Cassandra…")
def cassandra_probe():
    return sources.probe_cassandra(settings)


@st.cache_data(ttl=15, show_spinner="Checking consumer lag…")
def lag_probe():
    return sources.probe_consumer_lag(settings)


@st.cache_data(ttl=15, show_spinner="Probing HDFS…")
def hdfs_probe():
    return sources.probe_hdfs(settings)


@st.cache_data(ttl=15, show_spinner="Probing YARN…")
def yarn_probe():
    return sources.probe_yarn(settings)


def model_probe() -> sources.Probe:
    try:
        return sources.model_run_status(state.model_runs(), settings.scorer_interval_minutes)
    except Exception as exc:  # MySQL down: stage 3 already shows why
        return sources.Probe(False, f"cannot read `{settings.model_runs_table}`: {exc}")


def model_badge(p: sources.Probe) -> str:
    return "⚪ No runs yet" if not p.reachable else badge(p.ok)


if st.button("Re-check everything", icon=":material/refresh:"):
    st.cache_data.clear()

# --- MySQL --------------------------------------------------------------------------
schema, mysql_ok, mysql_msg = None, False, ""
try:
    eng = state.engine()
    try:
        schema = state.schema()
        mysql_ok, mysql_msg = True, f"`{schema.flagged.table}` found"
    except db.SchemaError as exc:
        mysql_msg = str(exc)
    stats = db.table_stats(eng, schema, settings)
except Exception as exc:
    stats, mysql_msg = [], f"cannot connect to {settings.database_label}: {exc}"

if mysql_ok and schema:
    n = next((s["rows"] for s in stats if s["table"] == schema.flagged.table), 0)
    mysql_msg = f"{n:,} flagged windows in `{schema.flagged.table}`"

kp, cp, fp = kafka_probe(), cassandra_probe(), sources.probe_files(settings)
lp, mp, hp, yp = lag_probe(), model_probe(), hdfs_probe(), yarn_probe()
st.dataframe(pd.DataFrame([
    {"Stage": "0 · Puller files (collection)", "Status": badge(fp.ok, fp.reachable), "Detail": fp.summary},
    {"Stage": "1 · Kafka (ingestion)", "Status": badge(kp.ok, kp.reachable), "Detail": kp.summary},
    {"Stage": "1b · Consumer lag (Kafka → stores)", "Status": badge(lp.ok, lp.reachable), "Detail": lp.summary},
    {"Stage": "2 · Cassandra (raw trades)", "Status": badge(cp.ok, cp.reachable), "Detail": cp.summary},
    {"Stage": "3 · MySQL (Spark results)", "Status": badge(mysql_ok), "Detail": mysql_msg},
    {"Stage": "4 · Spark model runs (MLlib K-means)", "Status": model_badge(mp), "Detail": mp.summary},
    {"Stage": "5 · HDFS (archive, features, models)", "Status": badge(hp.ok, hp.reachable), "Detail": hp.summary},
    {"Stage": "6 · YARN (Spark on Hadoop)", "Status": badge(yp.ok, yp.reachable), "Detail": yp.summary},
]).assign(Detail=lambda d: d["Detail"].str.replace("`", "", regex=False)),  # table cells don't render Markdown
    hide_index=True, width="stretch",
    column_config={"Detail": st.column_config.TextColumn(width="large")})
st.caption(f"Model runs are 🟢 when the last successful run is under {2 * settings.scorer_interval_minutes} min old "
           "(twice the scheduler interval). HDFS and YARN are an opt-in Compose profile (`hadoop`): "
           "⚪ Not running is expected on the default stack.")

with st.expander("Kafka / consumer lag / Cassandra details"):
    st.json({"kafka": {"bootstrap": settings.kafka_bootstrap, **kp.detail},
             "consumer_lag": lp.detail,
             "cassandra": {"host": settings.cassandra_host, **cp.detail}})

with st.expander("HDFS and YARN details"):
    if not hp.reachable and not yp.reachable:
        st.caption(f"Hadoop isn't running here (`{settings.webhdfs_url}`, `{settings.yarn_rm_url}`). "
                   "Start it with `COMPOSE_PROFILES=hadoop docker compose up -d`.")
    apps = yp.detail.get("spark_apps") or []
    if apps:
        st.markdown("**Last Spark applications on YARN**")
        st.dataframe(pd.DataFrame(apps), hide_index=True, width="stretch")
    elif yp.reachable:
        st.caption("YARN is up but has run no Spark applications yet.")
    st.json({"hdfs": hp.detail, "yarn": {k: v for k, v in yp.detail.items() if k != "spark_apps"}})

# --- MySQL tables -------------------------------------------------------------------------
st.subheader("MySQL tables")
if stats:
    st.dataframe(pd.DataFrame(stats), hide_index=True, width="stretch",
                 column_config={"latest": st.column_config.DatetimeColumn("Latest flag / window")})
else:
    st.caption("No tables yet.")

# --- Schema mapping -----------------------------------------------------------------------
st.subheader("How the dashboard reads the schema")
st.caption("Left: the name the dashboard uses. Right: the real column it found. A blank on the right means "
           "the dashboard can't show that field. Either the column doesn't exist yet or it has an unexpected "
           "name (add it to the alias lists in `db.py`).")
if schema:
    rows = [{"table": schema.flagged.table, "dashboard field": k, "real column": schema.flagged.columns.get(k, "")}
            for k in [*db.FLAGGED_ALIASES, *db.FEATURE_ALIASES]]
    if schema.markets:
        rows += [{"table": schema.markets.table, "dashboard field": k, "real column": schema.markets.columns.get(k, "")}
                 for k in db.MARKET_ALIASES]
    else:
        rows.append({"table": settings.markets_table, "dashboard field": "(table missing)", "real column": ""})
    st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
    unmapped = sorted(set(schema.flagged.real_columns) - set(schema.flagged.columns.values()))
    if unmapped:
        st.caption(f"Columns in `{schema.flagged.table}` the dashboard ignores: {', '.join(unmapped)}")
