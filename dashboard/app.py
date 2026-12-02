"""Polymarket anomaly dashboard — entrypoint.

Run:  streamlit run app.py
Pages live in views/ and are registered here with st.navigation.
"""

import streamlit as st

st.set_page_config(page_title="Polymarket Anomalies", page_icon="📈", layout="wide")

pages = [
    st.Page("views/overview.py", title="Flagged windows", icon=":material/warning:", default=True),
    st.Page("views/model.py", title="Model", icon=":material/hub:"),
    st.Page("views/market.py", title="Market drill-down", icon=":material/query_stats:"),
    st.Page("views/review.py", title="Validation", icon=":material/fact_check:"),
    st.Page("views/health.py", title="Pipeline health", icon=":material/monitor_heart:"),
]

st.navigation(pages).run()
