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
st.dataframe(pd.DataFrame([
    {"Stage": "0 · Puller files (collection)", "Status": badge(fp.ok, fp.reachable), "Detail": fp.summary},
    {"Stage": "1 · Kafka (ingestion)", "Status": badge(kp.ok, kp.reachable), "Detail": kp.summary},
    {"Stage": "2 · Cassandra (raw trades)", "Status": badge(cp.ok, cp.reachable), "Detail": cp.summary},
    {"Stage": "3 · MySQL (Spark results)", "Status": badge(mysql_ok), "Detail": mysql_msg},
]), hide_index=True, width="stretch",
    column_config={"Detail": st.column_config.TextColumn(width="large")})

with st.expander("Kafka / Cassandra details"):
    st.json({"kafka": {"bootstrap": settings.kafka_bootstrap, **kp.detail},
             "cassandra": {"host": settings.cassandra_host, **cp.detail}})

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
