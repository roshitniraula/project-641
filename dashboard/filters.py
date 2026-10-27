"""Sidebar filters shared by every page (kept in st.session_state)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import pandas as pd
import streamlit as st

RANGES = {
    "Last 24 hours": timedelta(hours=24),
    "Last 7 days": timedelta(days=7),
    "Last 30 days": timedelta(days=30),
    "All time": None,
}


@dataclass(frozen=True)
class Filters:
    since: datetime | None
    min_score: float | None
    categories: tuple[str, ...]
    search: str

    def apply(self, df: pd.DataFrame) -> pd.DataFrame:
        """Filters that are cheap to do in pandas (category, text search)."""
        out = df
        if self.categories:
            out = out[out["category"].isin(self.categories)]
        if self.search:
            s = self.search.lower()
            out = out[out["question"].str.lower().str.contains(s, regex=False)
                      | out["market_id"].str.lower().str.contains(s, regex=False)]
        return out


def _floor_to_minute(dt: datetime) -> datetime:
    # Rounding keeps the cache key stable across reruns within the same minute.
    return dt.replace(second=0, microsecond=0)


def sidebar() -> Filters:
    st.sidebar.header("Filters")
    label = st.sidebar.selectbox("Time range", list(RANGES), index=1, key="f_range")
    delta = RANGES[label]
    since = _floor_to_minute(datetime.now(timezone.utc) - delta) if delta else None

    min_score = st.sidebar.number_input(
        "Minimum anomaly score", min_value=0.0, value=0.0, step=0.5, key="f_min_score",
        help="Spark already only writes windows above its threshold; raise this to focus on the most extreme.",
    )
    search = st.sidebar.text_input("Search markets", key="f_search", placeholder="e.g. election, BTC")
    # Category options depend on the loaded data, so pages call category_picker() after loading.
    cats = tuple(st.session_state.get("f_categories", ()))
    return Filters(since=since, min_score=min_score or None, categories=cats, search=search.strip())


def category_picker(df: pd.DataFrame) -> None:
    options = sorted(df["category"].dropna().unique().tolist())
    # Drop stale selections that no longer exist in the data.
    current = [c for c in st.session_state.get("f_categories", []) if c in options]
    st.session_state["f_categories"] = current
    st.sidebar.multiselect("Category", options, key="f_categories")
