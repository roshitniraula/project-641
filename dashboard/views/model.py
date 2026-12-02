"""Model: the Spark MLlib K-means scoring runs (model_runs, CONTRACTS §5).

Shows the latest run's health, the elbow curve that picked k, how the scored
windows split across clusters, and the run history. A flag means "statistically
unusual, worth review", not evidence of wrongdoing.
"""

from datetime import datetime, timezone

import pandas as pd
import streamlit as st

import charts
import state
from config import settings

st.title("Model")
st.caption("Each scoring run clusters 15-minute market windows with K-means (Spark MLlib) and flags "
           "the windows furthest from their cluster centre for review.")

try:
    runs = state.model_runs()
except Exception as exc:  # connection refused, bad password ...
    st.error(f"**Can't read scoring runs** from `{settings.database_label}`.\n\n`{type(exc).__name__}: {exc}`")
    st.stop()

if runs.empty:
    st.info("No scoring runs yet. Run `docker compose run --rm spark-scorer` or wait for the scheduler.")
    st.stop()


def _age(ts: pd.Timestamp) -> str:
    if pd.isna(ts):
        return "unknown"
    mins = (datetime.now(timezone.utc) - ts.to_pydatetime()).total_seconds() / 60
    if mins < 90:
        return f"{mins:.0f} min ago"
    if mins < 48 * 60:
        return f"{mins / 60:.1f} h ago"
    return f"{mins / 1440:.1f} days ago"


def _int(v) -> str:
    return f"{int(v):,}" if pd.notna(v) else "—"


STATUS_ICON = {"succeeded": "🟢", "running": "🔵", "failed": "🔴"}

# --- KPI row: the latest run -----------------------------------------------------------
last = runs.iloc[0]
st.subheader("Latest run")
c = st.columns(4)
c[0].metric("Status", f"{STATUS_ICON.get(last['status'], '⚪')} {last['status']}", _age(last["started_at"]),
            delta_color="off", delta_arrow="off")
c[1].metric("Engine", last["engine"] or "—", last["spark_app_id"] if pd.notna(last["spark_app_id"]) else None,
            delta_color="off", delta_arrow="off")
c[2].metric("Chosen k", _int(last["k"]), f"source: {last['k_source']}" if pd.notna(last["k_source"]) else None,
            delta_color="off", delta_arrow="off")
c[3].metric("Windows flagged", _int(last["windows_flagged"]),
            f"of {_int(last['windows_scored'])} scored", delta_color="off", delta_arrow="off")
if last["status"] == "failed" and pd.notna(last["error"]):
    st.error(f"Latest run failed: {last['error']}")

# --- Pick a run for the charts -----------------------------------------------------------
st.divider()


def _label(i: int) -> str:
    r = runs.iloc[i]
    when = f"{r['started_at']:%b %d %H:%M} UTC" if pd.notna(r["started_at"]) else "?"
    return f"{when} · {r['status']} · {r['engine']} · k={_int(r['k'])} · {r['run_id'][:8]}"


default = next((i for i in range(len(runs)) if runs.iloc[i]["status"] == "succeeded"), 0)
idx = st.selectbox("Run shown in the charts", range(len(runs)), index=default, format_func=_label)
run = runs.iloc[idx]
st.caption(f"Run id `{run['run_id']}`. Flagged windows show this id on **Market drill-down** → Window details.")

left, right = st.columns(2)
with left:
    st.markdown("**Elbow curve: how k was chosen**")
    fig = charts.elbow_curve(run["elbow"], run["k"] if pd.notna(run["k"]) else None)
    if fig is None:
        st.caption("This run recorded no elbow curve (k was fixed, or the run failed before clustering).")
    else:
        st.plotly_chart(fig, width="stretch")
        st.caption("k is picked where the cost curve bends: adding clusters past that point barely lowers the cost.")
with right:
    st.markdown("**Cluster shares**")
    fig = charts.cluster_shares(run["cluster_shares"])
    if fig is None:
        st.caption("This run recorded no cluster shares.")
    else:
        st.plotly_chart(fig, width="stretch")
        shares = [s for s in (run["cluster_shares"] or []) if s is not None]
        if any(s < charts.SMALL_CLUSTER_SHARE for s in shares):
            st.caption("Clusters under 5% are **small**: windows here are measured against the nearest large cluster.")

# --- Run history --------------------------------------------------------------------------
st.divider()
st.subheader("Run history")
hist = runs.copy()
hist["duration_s"] = (hist["finished_at"] - hist["started_at"]).dt.total_seconds()
hist["status"] = hist["status"].map(lambda s: f"{STATUS_ICON.get(s, '⚪')} {s}")
hist["error"] = hist["error"].fillna("")
st.dataframe(
    hist[["started_at", "duration_s", "status", "engine", "k", "windows_scored", "windows_flagged",
          "model_path", "error", "run_id"]],
    hide_index=True, width="stretch",
    column_config={
        "started_at": st.column_config.DatetimeColumn("Started (UTC)", format="MMM D, HH:mm"),
        "duration_s": st.column_config.NumberColumn("Duration (s)", format="%.0f"),
        "status": st.column_config.TextColumn("Status"),
        "engine": st.column_config.TextColumn("Engine"),
        "k": st.column_config.NumberColumn("k", format="%d"),
        "windows_scored": st.column_config.NumberColumn("Scored", format="%d"),
        "windows_flagged": st.column_config.NumberColumn("Flagged", format="%d"),
        "model_path": st.column_config.TextColumn("Model path", width="medium"),
        "error": st.column_config.TextColumn("Error", width="large"),
        "run_id": st.column_config.TextColumn("Run id"),
    },
)
