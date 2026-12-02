"""Streamlit caching layer: one engine per process, short-TTL query caches.

Views import from here rather than calling db.* directly, so every page shares
the same cache and the same error handling.
"""

from __future__ import annotations

from datetime import datetime

import pandas as pd
import streamlit as st

import db
from config import settings


@st.cache_resource(show_spinner=False)
def engine():
    return db.make_engine(settings)


@st.cache_data(ttl=settings.cache_ttl_seconds, show_spinner=False)
def schema() -> db.Schema:
    return db.discover_schema(engine(), settings)


@st.cache_data(ttl=settings.cache_ttl_seconds, show_spinner="Loading flagged windows…")
def flagged(since: datetime | None, min_score: float | None, market_id: str | None = None) -> pd.DataFrame:
    return db.fetch_flagged(engine(), schema(), since=since, min_score=min_score,
                            market_id=market_id, limit=settings.max_rows)


@st.cache_data(ttl=settings.cache_ttl_seconds, show_spinner="Loading scoring runs…")
def model_runs() -> pd.DataFrame:
    return db.fetch_model_runs(engine(), settings)


@st.cache_data(ttl=settings.cache_ttl_seconds, show_spinner=False)
def market(market_id: str) -> dict | None:
    return db.fetch_market(engine(), schema(), market_id)


def reviews() -> pd.DataFrame:
    # Not cached: a reviewer should see their own save immediately.
    return db.fetch_reviews(engine(), settings)


def clear_caches() -> None:
    st.cache_data.clear()


def load_schema_or_stop() -> db.Schema:
    """Get the schema, or render a helpful explanation and stop the page."""
    try:
        return schema()
    except db.SchemaError as exc:
        st.warning("**The results table isn't ready yet.**\n\n" + str(exc))
        st.caption("Tip for local dev: `python scripts/seed_dev_data.py` creates sample tables "
                   "so you can build the UI before the Spark job writes real rows.")
        st.stop()
    except Exception as exc:  # connection refused, bad password, unknown database ...
        st.error(f"**Can't connect to MySQL** at `{settings.database_label}`.\n\n`{type(exc).__name__}: {exc}`")
        st.caption("Is the container up? `docker compose ps` should show polymarket-mysql as Up. "
                   "Running outside Docker? Set MYSQL_HOST=localhost.")
        st.stop()
