import os
import json
import pandas as pd
import streamlit as st
import streamlit.components.v1 as components
from sqlalchemy import create_engine, text

st.set_page_config(
    page_title="Polymarket Anomaly Monitor",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# Streamline viewport margins for custom component
st.markdown(
    """
    <style>
        .block-container {
            padding: 0rem !important;
            max-width: 100% !important;
        }
        header[data-testid="stHeader"] {
            display: none !important;
        }
        footer {
            display: none !important;
        }
        #MainMenu {
            visibility: hidden !important;
        }
    </style>
    """,
    unsafe_allow_html=True,
)

# Option A: Serve the built dist directory locally
dist_dir = os.path.join(os.path.dirname(__file__), "dist")

DB_USER = os.getenv("MYSQL_USER", "app")
DB_PASSWORD = os.getenv("MYSQL_PASSWORD", "apppass")
DB_HOST = os.getenv("MYSQL_HOST", "127.0.0.1")
DB_PORT = os.getenv("MYSQL_PORT", "3306")
DB_NAME = os.getenv("MYSQL_DATABASE", "polymarket")

@st.cache_resource
def get_engine():
    connection_url = f"mysql+pymysql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
    return create_engine(connection_url, pool_recycle=3600, connect_args={"connect_timeout": 3})

@st.cache_data(ttl=30)
def load_flagged_windows_data():
    """Reads flagged_windows joined with markets from MySQL, else the built-in sample rows.

    Returns {"source": "mysql" | "sample", "reason": why the sample is shown (or None), "rows": [...]},
    so the page can say which one it is showing: sample rows must never pass for live results.
    """
    try:
        engine = get_engine()
        query = text("""
            SELECT 
                m.market_id,
                m.question,
                m.category,
                CAST(m.current_odds AS FLOAT) as current_odds,
                CAST(m.resolution_date AS CHAR) as resolution_date,
                CAST(f.window_start AS CHAR) as window_start,
                CAST(f.window_end AS CHAR) as window_end,
                CAST(f.anomaly_score AS FLOAT) as anomaly_score,
                f.trade_count,
                CAST(f.volume AS FLOAT) as volume,
                CAST(f.z_score_volume AS FLOAT) as z_score_volume,
                m.rules_text
            FROM flagged_windows f
            INNER JOIN markets m ON f.market_id = m.market_id
            ORDER BY f.anomaly_score DESC;
        """)
        with engine.connect() as conn:
            df = pd.read_sql(query, conn)
            if not df.empty:
                return {"source": "mysql", "reason": None, "rows": df.to_dict(orient="records")}
        reason = "flagged_windows has no rows yet (run the scorer)"
    except Exception as e:
        # MySQL offline, wrong schema or wrong credentials: say which, in place of a silent fallback.
        # pandas and SQLAlchemy wrap the driver's error (the wrapper's text starts with the SQL), so report the root.
        root = e
        while (getattr(root, "orig", None) or root.__cause__) is not None:
            root = getattr(root, "orig", None) or root.__cause__
        reason = f"{type(root).__name__}: {str(root).strip().splitlines()[0][:200]}"

    # Built-in seed data matching mock_seed.sql + surveillance test cases
    return {"source": "sample", "reason": reason, "rows": [
        {
            "market_id": "mkt-fed-rate-nov",
            "question": "Will the Fed cut rates by >= 50 bps in Nov?",
            "category": "Economics",
            "current_odds": 0.28,
            "resolution_date": "2026-11-05 18:00:00",
            "window_start": "2026-09-28 10:15:00",
            "window_end": "2026-09-28 10:30:00",
            "anomaly_score": 3.82,
            "trade_count": 1420,
            "volume": 89400.0,
            "z_score_volume": 4.12,
            "rules_text": "Resolves YES if the target federal funds rate range is reduced by at least 50 bps at the November FOMC meeting based on the official Federal Reserve press release."
        },
        {
            "market_id": "mkt-btc-100k",
            "question": "Will Bitcoin reach $100k before Q4 2026?",
            "category": "Crypto",
            "current_odds": 0.64,
            "resolution_date": "2026-10-01 00:00:00",
            "window_start": "2026-09-28 10:00:00",
            "window_end": "2026-09-28 10:15:00",
            "anomaly_score": 2.45,
            "trade_count": 830,
            "volume": 41200.0,
            "z_score_volume": 2.31,
            "rules_text": "Resolves YES based on CoinGecko volume-weighted spot index exceeding $100,000 before October 1, 2026 UTC midnight."
        },
        {
            "market_id": "mkt-sec-chair",
            "question": "Will SEC Chair announce resignation before year-end?",
            "category": "Politics",
            "current_odds": 0.19,
            "resolution_date": "2026-12-31 23:59:59",
            "window_start": "2026-09-28 09:45:00",
            "window_end": "2026-09-28 10:00:00",
            "anomaly_score": 2.89,
            "trade_count": 980,
            "volume": 64500.0,
            "z_score_volume": 3.14,
            "rules_text": "Resolves YES if official statements from the SEC or White House confirm resignation or intention to resign prior to December 31, 2026."
        },
        {
            "market_id": "mkt-eth-etf-flow",
            "question": "Will Ethereum spot ETF net weekly inflows exceed $1B in Oct?",
            "category": "Crypto",
            "current_odds": 0.42,
            "resolution_date": "2026-10-31 23:59:59",
            "window_start": "2026-09-28 09:30:00",
            "window_end": "2026-09-28 09:45:00",
            "anomaly_score": 1.84,
            "trade_count": 510,
            "volume": 28900.0,
            "z_score_volume": 1.76,
            "rules_text": "Resolves YES according to Farside Investors daily net aggregated weekly inflow tracking across all approved US spot ETH funds."
        },
        {
            "market_id": "mkt-cpi-us",
            "question": "Will US core CPI print > 3.2% in October report?",
            "category": "Economics",
            "current_odds": 0.35,
            "resolution_date": "2026-10-15 12:30:00",
            "window_start": "2026-09-28 08:30:00",
            "window_end": "2026-09-28 08:45:00",
            "anomaly_score": 3.15,
            "trade_count": 1140,
            "volume": 72100.0,
            "z_score_volume": 3.65,
            "rules_text": "Resolves according to the Bureau of Labor Statistics initial release for monthly Core Consumer Price Index year-over-year percentage."
        },
        {
            "market_id": "mkt-election-nv",
            "question": "Will Nevada Senate margin be < 1% in final certified results?",
            "category": "Politics",
            "current_odds": 0.51,
            "resolution_date": "2026-11-20 00:00:00",
            "window_start": "2026-09-28 07:15:00",
            "window_end": "2026-09-28 07:30:00",
            "anomaly_score": 2.62,
            "trade_count": 760,
            "volume": 53800.0,
            "z_score_volume": 2.78,
            "rules_text": "Resolves YES if official Secretary of State certified vote differential between top two candidates is strictly less than 1.00%."
        },
        {
            "market_id": "mkt-sol-flip-eth",
            "question": "Will Solana market cap surpass Ethereum in 2026?",
            "category": "Crypto",
            "current_odds": 0.14,
            "resolution_date": "2026-12-31 23:59:59",
            "window_start": "2026-09-28 01:30:00",
            "window_end": "2026-09-28 01:45:00",
            "anomaly_score": 2.18,
            "trade_count": 620,
            "volume": 38700.0,
            "z_score_volume": 2.05,
            "rules_text": "Resolves YES if CoinMarketCap circulating market capitalization of SOL exceeds ETH at any recorded 1-minute close before Jan 1, 2027."
        },
        {
            "market_id": "mkt-ecb-rate-cut",
            "question": "Will ECB cut deposit facility rate by 25 bps at Oct meeting?",
            "category": "Economics",
            "current_odds": 0.78,
            "resolution_date": "2026-10-17 14:15:00",
            "window_start": "2026-09-27 22:00:00",
            "window_end": "2026-09-27 22:15:00",
            "anomaly_score": 2.74,
            "trade_count": 890,
            "volume": 49200.0,
            "z_score_volume": 2.88,
            "rules_text": "Resolves YES if European Central Bank Governing Council lowers deposit facility rate by exactly 25 basis points."
        },
        {
            "market_id": "mkt-oil-geopol",
            "question": "Will Brent Crude settle above $95/barrel before Nov 1?",
            "category": "Economics",
            "current_odds": 0.31,
            "resolution_date": "2026-11-01 17:00:00",
            "window_start": "2026-09-27 16:30:00",
            "window_end": "2026-09-27 16:45:00",
            "anomaly_score": 3.02,
            "trade_count": 1050,
            "volume": 68900.0,
            "z_score_volume": 3.42,
            "rules_text": "Resolves YES based on ICE Brent Crude front-month official daily settlement price exceeding $95.00 before November 1, 2026."
        },
        {
            "market_id": "mkt-ai-gpt5",
            "question": "Will next-generation frontier LLM be released publicly by Q4?",
            "category": "Politics",
            "current_odds": 0.47,
            "resolution_date": "2026-10-01 00:00:00",
            "window_start": "2026-09-26 14:00:00",
            "window_end": "2026-09-26 14:15:00",
            "anomaly_score": 1.95,
            "trade_count": 590,
            "volume": 34100.0,
            "z_score_volume": 1.89,
            "rules_text": "Resolves YES if major AI research lab releases successor flagship frontier model for general public access before October 1, 2026."
        }
    ]}

if os.path.exists(dist_dir):
    # Declare bi-directional custom component
    polymarket_monitor = components.declare_component(
        "polymarket_anomaly_monitor",
        path=dist_dir
    )
    
    # Fetch backend data from MySQL
    loaded = load_flagged_windows_data()
    if loaded["source"] == "mysql":
        st.success(f"Live data: MySQL {DB_HOST}:{DB_PORT}/{DB_NAME}, {len(loaded['rows'])} flagged windows")
    else:
        st.warning(f"Sample data, not live results. {loaded['reason']}")

    # Render full viewport
    interaction = polymarket_monitor(data=loaded["rows"], key="monitor_dashboard")

    # Handle component callbacks
    if interaction and isinstance(interaction, dict):
        if interaction.get("event") == "refresh_request":
            st.cache_data.clear()
            st.cache_resource.clear()
            st.rerun()
else:
    # Option B: Or iframe the hosted deployment URL
    components.iframe(
        src="https://your-hosted-polymarket-monitor.run.app",
        height=940,
        scrolling=True
    )
