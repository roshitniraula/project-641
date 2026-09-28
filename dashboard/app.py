import os
import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text

st.set_page_config(page_title="Polymarket Anomaly Surveillance", layout="wide")

DB_USER = os.getenv("MYSQL_USER", "app")
DB_PASSWORD = os.getenv("MYSQL_PASSWORD", "apppass")
DB_HOST = os.getenv("MYSQL_HOST", "127.0.0.1")
DB_PORT = os.getenv("MYSQL_PORT", "3306")
DB_NAME = os.getenv("MYSQL_DATABASE", "polymarket")

@st.cache_resource
def get_engine():
    connection_url = f"mysql+pymysql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
    return create_engine(connection_url, pool_recycle=3600)

def fetch_flagged_windows(min_score: float):
    engine = get_engine()
    query = text("""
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
            m.rules_text
        FROM flagged_windows f
        INNER JOIN markets m ON f.market_id = m.market_id
        WHERE f.anomaly_score >= :min_score
        ORDER BY f.anomaly_score DESC;
    """)
    with engine.connect() as conn:
        return pd.read_sql(query, conn, params={"min_score": min_score})

st.title("🚨 Polymarket Anomaly Surveillance")
st.caption("Live detection and surveillance of high-volatility trade windows.")

col_filter, col_refresh = st.columns([4, 1])
with col_filter:
    score_threshold = st.slider("Anomaly Score Threshold", 0.0, 5.0, 1.5, 0.1)
with col_refresh:
    st.write("")
    if st.button("Refresh Table", use_container_width=True):
        st.cache_data.clear()

try:
    df = fetch_flagged_windows(score_threshold)

    if df.empty:
        st.info("No flagged windows found exceeding the current anomaly threshold.")
    else:
        m1, m2, m3 = st.columns(3)
        m1.metric("Flagged Windows", len(df))
        m2.metric("Peak Anomaly Score", f"{df['anomaly_score'].max():.2f}")
        m3.metric("Aggregate Flagged Volume", f"${df['volume'].sum():,.2f}")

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

        st.dataframe(
            df[display_cols].style.format({
                "anomaly_score": "{:.2f}",
                "current_odds": "{:.2%}",
                "volume": "${:,.2f}",
                "z_score_volume": "{:.2f}"
            }),
            use_container_width=True
        )

        st.divider()
        st.subheader("Market Context & Rules Inspection")
        market_choice = st.selectbox("Inspect rules text for market:", df["question"].unique())
        selected_rules = df[df["question"] == market_choice]["rules_text"].iloc[0]
        st.text_area("Market Rules & Resolution Criteria", selected_rules, height=120)

except Exception as err:
    st.error(f"Database connection error: {err}")
    st.caption("Verify that the MySQL container is active and `mock_seed.sql` has run.")
