"""Flagged windows: the main table, sorted by anomaly score (build plan task 3)."""

from datetime import datetime, timezone

import pandas as pd
import streamlit as st

import charts
import filters
import state
from config import settings
from db import FEATURE_LABELS

schema = state.load_schema_or_stop()
f = filters.sidebar()

if st.sidebar.button("Refresh data", icon=":material/refresh:", width="stretch"):
    state.clear_caches()
    st.rerun()

raw = state.flagged(f.since, f.min_score)
filters.category_picker(raw)
df = f.apply(raw)

st.title("Flagged windows")
st.caption(f"Time windows the Spark K-means job scored as far from every cluster centroid. "
           f"Source: `{schema.flagged.table}` on `{settings.database_label}`. All times UTC.")
st.caption("A flag means \"statistically unusual, worth a closer look\". Analysts decide; it is not evidence of wrongdoing.")

if df.empty:
    st.info("No flagged windows match these filters. Widen the time range or lower the minimum score.")
    st.stop()

# --- KPI row --------------------------------------------------------------
latest_col = "flagged_at" if "flagged_at" in df.columns else "window_start"
latest = df[latest_col].max()
age = datetime.now(timezone.utc) - latest.to_pydatetime() if pd.notna(latest) else None

k1, k2, k3, k4 = st.columns(4)
k1.metric("Flagged windows", f"{len(df):,}")
k2.metric("Markets affected", f"{df['market_id'].nunique():,}")
k3.metric("Highest score", f"{df['anomaly_score'].max():.2f}")
if age is not None:
    hours = age.total_seconds() / 3600
    k4.metric("Most recent flag", f"{hours:.0f} h ago" if hours >= 1 else f"{age.seconds // 60} min ago",
              help=f"Based on `{latest_col}`")

# --- Main table -----------------------------------------------------------
feature_cols = [c for c in schema.feature_columns if c in df.columns]
show = ["question", "category", "window_start", "window_end", "anomaly_score", *feature_cols]
show = [c for c in show if c in df.columns]
max_score = float(df["anomaly_score"].max()) or 1.0

col_cfg = {
    "question": st.column_config.TextColumn("Market", width="large"),
    "category": st.column_config.TextColumn("Category"),
    "window_start": st.column_config.DatetimeColumn("Window start", format="MMM D, HH:mm"),
    "window_end": st.column_config.DatetimeColumn("Window end", format="MMM D, HH:mm"),
    "anomaly_score": st.column_config.ProgressColumn(
        "Anomaly score", format="%.2f", min_value=0.0, max_value=max_score),
    **{c: st.column_config.NumberColumn(FEATURE_LABELS.get(c, c), format="%.3g") for c in feature_cols},
}

st.subheader("Highest-scoring windows")
st.caption("Select a row, then open it in the drill-down to see its features and trace it back through the pipeline.")
event = st.dataframe(
    df[show], column_config=col_cfg, hide_index=True, width="stretch",
    height=420, on_select="rerun", selection_mode="single-row", key="overview_table",
)

selected = event.selection.rows if event and event.selection else []
c1, c2, _ = st.columns([1.2, 1, 3])
if selected:
    row = df.iloc[selected[0]]
    if c1.button(f"Open drill-down →", type="primary", width="stretch"):
        st.session_state["selected_market"] = row["market_id"]
        st.session_state["selected_window"] = row["window_key"]
        st.switch_page("views/market.py")
else:
    c1.button("Open drill-down →", disabled=True, width="stretch")

c2.download_button(
    "Download CSV", df[show + ["market_id"]].to_csv(index=False).encode(),
    file_name="flagged_windows.csv", mime="text/csv", width="stretch",
)

# --- Charts ---------------------------------------------------------------
left, right = st.columns([3, 2])
with left:
    st.subheader("When anomalies happened")
    st.plotly_chart(charts.timeline(df), width="stretch")
with right:
    st.subheader("Markets flagged most often")
    st.plotly_chart(charts.top_markets(df), width="stretch")

with st.expander("Score distribution"):
    st.caption("A long right tail is expected: most flagged windows sit just above Spark's threshold.")
    st.plotly_chart(charts.score_histogram(df), width="stretch")
