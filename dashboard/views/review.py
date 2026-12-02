"""Validation write-up support (build plan task 5).

Two questions the write-up has to answer:
  1. Spot-check: of the flagged windows we looked at, how many tell a real story?
  2. Known-event check: does the model catch a market with a *known* news-driven swing?
"""

from datetime import datetime, time, timedelta, timezone

import pandas as pd
import streamlit as st

import state

state.load_schema_or_stop()
st.title("Validation")

all_flags = state.flagged(None, None)  # validation always looks at everything, not the sidebar filters
reviews = state.reviews()

# --- 1. Spot-check reviewer agreement rate ----------------------------------------------------
st.subheader("1 · Spot-check results")
if reviews.empty:
    st.info("No reviews yet. Open a window in **Market drill-down** and use the *Review this window* form.")
else:
    merged = reviews.merge(
        all_flags[["window_key", "question", "window_start", "anomaly_score"]], on="window_key", how="left")
    n = len(merged)
    plausible = int((merged["verdict"] == "plausible").sum())
    fp = int((merged["verdict"] == "false_positive").sum())
    decided = plausible + fp
    c = st.columns(4)
    c[0].metric("Windows reviewed", n)
    c[1].metric("Plausible", plausible)
    c[2].metric("False positives", fp)
    c[3].metric("Reviewer agreement rate", f"{plausible / decided:.0%}" if decided else "—",
                help="plausible ÷ (plausible + false positive). 'Unsure' is excluded.")
    if n < 10:
        st.caption(f"Only {n} reviewed so far. Aim for at least 10–20 spread across score levels "
                   "so the reviewer agreement rate means something.")

    merged[["news_link", "note", "reviewer"]] = merged[["news_link", "note", "reviewer"]].fillna("")
    st.dataframe(
        merged[["question", "window_start", "anomaly_score", "verdict", "news_link", "note", "reviewer", "reviewed_at"]]
        .sort_values("anomaly_score", ascending=False),
        hide_index=True, width="stretch",
        column_config={
            "question": st.column_config.TextColumn("Market", width="large"),
            "window_start": st.column_config.DatetimeColumn("Window", format="MMM D, HH:mm"),
            "anomaly_score": st.column_config.NumberColumn("Score", format="%.2f"),
            "verdict": st.column_config.TextColumn("Verdict"),
            "news_link": st.column_config.LinkColumn("News"),
            "note": st.column_config.TextColumn("Notes", width="large"),
            "reviewer": st.column_config.TextColumn("Reviewer"),
            "reviewed_at": st.column_config.DatetimeColumn("Reviewed", format="MMM D, HH:mm"),
        },
    )

    lines = [
        "## Validation: manual spot-check of flagged windows", "",
        f"- Windows reviewed: **{n}**",
        f"- Plausible (real news/market story): **{plausible}**",
        f"- False positives: **{fp}**",
        f"- Reviewer agreement rate: **{plausible / decided:.0%}**" if decided else "- Reviewer agreement rate: n/a",
        "", "| Market | Window (UTC) | Score | Verdict | Evidence |", "|---|---|---|---|---|",
    ]
    for _, r in merged.sort_values("anomaly_score", ascending=False).iterrows():
        ws = f"{r['window_start']:%Y-%m-%d %H:%M}" if pd.notna(r["window_start"]) else "?"
        ev = (r["note"] or "").replace("|", "/").replace("\n", " ")
        if r["news_link"]:
            ev += f" [source]({r['news_link']})"
        score = f"{r['anomaly_score']:.2f}" if pd.notna(r["anomaly_score"]) else "?"
        lines.append(f"| {r['question']} | {ws} | {score} | {r['verdict']} | {ev} |")
    st.download_button("Download as Markdown for the write-up", "\n".join(lines).encode(),
                       file_name="validation_spot_check.md", mime="text/markdown")

# --- 2. Known-event check ----------------------------------------------------------
st.divider()
st.subheader("2 · Did we catch a known news event?")
st.caption("Pick a market where you *know* the price swung on real news, give the date, "
           "and check whether any flagged window lands near it.")

if all_flags.empty:
    st.info("No flagged windows in the database yet.")
    st.stop()

markets = (all_flags.groupby("market_id")["question"].first().sort_values())
c1, c2, c3 = st.columns([3, 1.2, 1])
mid = c1.selectbox("Market", markets.index, format_func=lambda m: markets[m][:100])
day = c2.date_input("News date (UTC)", value=datetime.now(timezone.utc).date())
tol = c3.number_input("± hours", min_value=1, max_value=168, value=24)

event_ts = pd.Timestamp(datetime.combine(day, time(12, 0)), tz="UTC")
hits = all_flags[(all_flags["market_id"] == mid)
                 & ((all_flags["window_start"] - event_ts).abs() <= timedelta(hours=int(tol) + 12))]
if hits.empty:
    st.warning(f"No flagged windows within ±{tol} h of {day}: a possible **miss**. Worth noting in the write-up "
               "along with why (threshold too high? window too wide? trades not ingested that day?).")
else:
    st.success(f"**Caught**: {len(hits)} flagged window(s) near {day}, peak score {hits['anomaly_score'].max():.2f}.")
    st.dataframe(hits[["window_start", "window_end", "anomaly_score"]].sort_values("window_start")
                 if "window_end" in hits.columns else hits[["window_start", "anomaly_score"]],
                 hide_index=True, width="stretch")
