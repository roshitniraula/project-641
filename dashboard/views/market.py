"""One market: its flagged windows, why each was unusual, and the end-to-end trace."""

import pandas as pd
import streamlit as st

import charts
import db
import filters
import sources
import state
from config import settings

schema = state.load_schema_or_stop()
f = filters.sidebar()
raw = state.flagged(f.since, f.min_score)
filters.category_picker(raw)
df = f.apply(raw)

st.title("Market drill-down")
if df.empty:
    st.info("No flagged windows match the sidebar filters.")
    st.stop()

# --- Pick a market (ordered by its worst window) ---------------------------
summary = (df.groupby("market_id")
             .agg(question=("question", "first"), peak=("anomaly_score", "max"), n=("window_key", "count"))
             .sort_values("peak", ascending=False))
options = summary.index.tolist()
preselect = st.session_state.get("selected_market")
idx = options.index(preselect) if preselect in options else 0

market_id = st.selectbox(
    "Market", options, index=idx,
    format_func=lambda m: f"{summary.at[m, 'question'][:90]}  ·  peak {summary.at[m, 'peak']:.2f}  ·  {summary.at[m, 'n']} window(s)",
)
if market_id != preselect:
    st.session_state["selected_market"] = market_id
    st.session_state.pop("selected_window", None)

mdf = df[df["market_id"] == market_id].sort_values("window_start")
meta = state.market(market_id) or {}

# --- Market header ----------------------------------------------------------
st.subheader(meta.get("question") or mdf["question"].iloc[0])
cols = st.columns(4)
cols[0].metric("Category", str(meta.get("category") or mdf["category"].iloc[0]))
odds = meta.get("current_odds")
try:
    cols[1].metric("Current odds (Yes)", f"{float(odds):.0%}" if odds is not None else "—")
except (TypeError, ValueError):
    cols[1].metric("Current odds", str(odds))
end = meta.get("end_date")
cols[2].metric("Resolves", pd.to_datetime(end).strftime("%b %d, %Y") if end is not None and pd.notna(end) else "—")
cols[3].metric("Flagged windows", len(mdf))

if meta.get("slug"):
    st.link_button("View on Polymarket", f"https://polymarket.com/event/{meta['slug']}", icon=":material/open_in_new:")

if meta.get("description"):
    with st.expander("Market rules / description (unstructured text)"):
        st.write(meta["description"])
elif schema.markets is None:
    st.caption(f"No `{settings.markets_table}` table yet, so only the market id is shown.")

# --- Pick a window ------------------------------------------------------------
windows = mdf.sort_values("anomaly_score", ascending=False)
wkeys = windows["window_key"].tolist()
wsel = st.session_state.get("selected_window")
widx = wkeys.index(wsel) if wsel in wkeys else 0


def _wlabel(k: str) -> str:
    r = windows.set_index("window_key").loc[k]
    end_txt = f" – {r['window_end']:%H:%M}" if "window_end" in r and pd.notna(r["window_end"]) else ""
    return f"{r['window_start']:%b %d %H:%M}{end_txt} UTC  ·  score {r['anomaly_score']:.2f}"


wkey = st.selectbox("Window", wkeys, index=widx, format_func=_wlabel)
st.session_state["selected_window"] = wkey
win = windows.set_index("window_key").loc[wkey]

st.plotly_chart(charts.market_score_history(mdf, wkey), width="stretch")

left, right = st.columns([3, 2])
with left:
    st.markdown("**What made this window unusual**")
    feats = [c for c in schema.feature_columns if c in df.columns]
    fig = charts.feature_percentiles(win, df, feats)
    if fig is None:
        st.caption("No feature columns found in the results table yet (Spark step 3).")
    else:
        st.caption("Each bar is this window's percentile among *all* flagged windows; red bars are in the top 10%. "
                   "Labels show the raw value.")
        st.plotly_chart(fig, width="stretch")
with right:
    st.markdown("**Window details**")
    details = {k: win.get(k) for k in ["window_start", "window_end", "anomaly_score", "cluster_id", "flagged_at"]
               if k in win.index}
    details["market_id"] = market_id
    run_id = win.get("run_id") if "run_id" in win.index else None
    details["run_id"] = run_id if run_id is not None and pd.notna(run_id) else "—"
    st.dataframe(pd.DataFrame({"field": list(details), "value": [str(v) for v in details.values()]}),
                 hide_index=True, width="stretch")
    if details["run_id"] != "—":
        st.caption("`run_id` is the scoring run that flagged this window; see the **Model** page for its "
                   "elbow curve and k.")

# --- End-to-end trace (build plan task 4) ---------------------------------------
st.divider()
st.subheader("Trace this window back through the pipeline")
st.caption("Kafka → Cassandra → Spark → MySQL. This pulls the raw trades for this market and time window "
           f"straight from Cassandra (`{settings.cassandra_keyspace}.{settings.cassandra_table}`).")
if st.button("Fetch raw trades from Cassandra", icon=":material/manage_search:"):
    end_ts = win["window_end"].to_pydatetime() if "window_end" in win.index and pd.notna(win["window_end"]) else None
    trades, msg = sources.trades_for_window(settings, market_id, win["window_start"].to_pydatetime(), end_ts)
    (st.success if trades is not None and not trades.empty else st.warning)(msg)
    if trades is not None and not trades.empty:
        st.dataframe(trades, width="stretch", hide_index=True)
        if "trade_count" in win.index and pd.notna(win["trade_count"]):
            match = int(win["trade_count"]) == len(trades)
            (st.success if match else st.info)(
                f"Spark counted {int(win['trade_count'])} trade(s) for this window; Cassandra returned {len(trades)}"
                + (" ✔ they match." if match else " (a mismatch can mean the 500-row cap, or late-arriving trades)."))

# --- Review (feeds the Validation page) -------------------------------------------
st.divider()
st.subheader("Review this window")
existing = state.reviews()
prev = existing[existing["window_key"] == wkey].iloc[0] if not existing.empty and wkey in set(existing["window_key"]) else None
verdicts = {"plausible": "Plausible: there's a real story", "false_positive": "False positive", "unsure": "Unsure"}

with st.form("review", clear_on_submit=False):
    v = st.radio("Does the flag make sense?", list(verdicts), format_func=verdicts.get, horizontal=True,
                 index=list(verdicts).index(prev["verdict"]) if prev is not None else 0)
    link = st.text_input("News link that explains the move (optional)", value=(prev["news_link"] or "") if prev is not None else "")
    note = st.text_area("Notes", value=(prev["note"] or "") if prev is not None else "",
                        placeholder="e.g. Price jumped 0.32 → 0.71 right after the debate; volume 8x the 7-day baseline.")
    who = st.text_input("Reviewer", value=st.session_state.get("reviewer", ""))
    if st.form_submit_button("Save review", type="primary"):
        st.session_state["reviewer"] = who
        db.save_review(state.engine(), settings, window_key=wkey, market_id=market_id, verdict=v,
                       note=note, news_link=link, reviewer=who)
        st.success("Saved. It now counts toward the Validation page.")
