"""Plotly figure builders. One place for colours and chart styling.

Palette: validated categorical/sequential steps (blue = primary series),
status red reserved for "above threshold" only. Every chart is single-series or
uses one sequential hue, so no legend juggling is needed.
"""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go

from db import FEATURE_LABELS

BLUE = "#2a78d6"
BLUE_LIGHT = "#86b6ef"
CRITICAL = "#d03b3b"   # status colour: only for "this is the selected / most extreme"
SEQ_BLUE = ["#cde2fb", "#86b6ef", "#3987e5", "#256abf", "#104281"]


def _style(fig: go.Figure, height: int = 320) -> go.Figure:
    fig.update_layout(
        height=height,
        margin=dict(l=8, r=8, t=8, b=8),
        hoverlabel=dict(font_size=12),
        showlegend=False,
        bargap=0.25,
    )
    fig.update_xaxes(showgrid=False, zeroline=False, title_font_size=12)
    fig.update_yaxes(gridcolor="rgba(128,128,128,0.15)", zeroline=False, title_font_size=12)
    return fig


def human(v: float) -> str:
    """188000 -> '188k', 0.1042 -> '0.104', 442 -> '442'."""
    a = abs(v)
    for div, suf in ((1e9, "B"), (1e6, "M"), (1e3, "k")):
        if a >= div:
            return f"{v / div:.3g}{suf}"
    return f"{v:.3g}"


def _short(text: str, n: int = 60) -> str:
    text = str(text)
    return text if len(text) <= n else text[: n - 1] + "…"


def timeline(df: pd.DataFrame) -> go.Figure:
    """Every flagged window: when it happened vs how anomalous it was."""
    d = df.assign(market=df["question"].map(_short))
    fig = px.scatter(
        d, x="window_start", y="anomaly_score",
        custom_data=["market", "category"],
        labels={"window_start": "Window start (UTC)", "anomaly_score": "Anomaly score"},
    )
    fig.update_traces(
        marker=dict(size=9, color=BLUE, opacity=0.8, line=dict(width=1.5, color="rgba(255,255,255,0.9)")),
        hovertemplate="<b>%{customdata[0]}</b><br>%{customdata[1]}<br>"
                      "%{x|%b %d %H:%M} UTC<br>Score %{y:.2f}<extra></extra>",
    )
    return _style(fig)


def top_markets(df: pd.DataFrame, n: int = 10) -> go.Figure:
    """Markets with the most flagged windows; bar length = count."""
    g = (df.groupby(["market_id", "question"], as_index=False)
           .agg(windows=("window_key", "count"), max_score=("anomaly_score", "max"))
           .sort_values(["windows", "max_score"], ascending=False).head(n))
    g["label"] = g["question"].map(lambda q: _short(q, 45))
    g = g.iloc[::-1]  # largest on top
    fig = go.Figure(go.Bar(
        x=g["windows"], y=g["label"], orientation="h",
        marker=dict(color=BLUE, cornerradius=4),
        text=g["windows"], textposition="outside", cliponaxis=False,
        customdata=g[["question", "max_score"]],
        hovertemplate="<b>%{customdata[0]}</b><br>%{x} flagged window(s)<br>"
                      "Peak score %{customdata[1]:.2f}<extra></extra>",
    ))
    fig.update_xaxes(title="Flagged windows", showticklabels=False)
    fig.update_yaxes(gridcolor="rgba(0,0,0,0)")
    return _style(fig, height=max(240, 34 * len(g) + 40))


def score_histogram(df: pd.DataFrame) -> go.Figure:
    fig = px.histogram(df, x="anomaly_score", nbins=30,
                       labels={"anomaly_score": "Anomaly score"})
    fig.update_traces(marker=dict(color=BLUE, line=dict(width=1, color="rgba(255,255,255,0.6)")),
                      hovertemplate="Score %{x}<br>%{y} window(s)<extra></extra>")
    fig.update_yaxes(title="Windows")
    return _style(fig, height=260)


def market_score_history(df: pd.DataFrame, selected_key: str | None = None) -> go.Figure:
    """One market's flagged windows over time; the selected window is marked."""
    d = df.sort_values("window_start")
    fig = go.Figure(go.Scatter(
        x=d["window_start"], y=d["anomaly_score"], mode="lines+markers",
        line=dict(color=BLUE, width=2), marker=dict(size=9, color=BLUE),
        hovertemplate="%{x|%b %d %H:%M} UTC<br>Score %{y:.2f}<extra></extra>",
    ))
    if selected_key is not None:
        s = d[d["window_key"] == selected_key]
        if not s.empty:
            fig.add_trace(go.Scatter(
                x=s["window_start"], y=s["anomaly_score"], mode="markers",
                marker=dict(size=15, color=CRITICAL, line=dict(width=2, color="white")),
                hovertemplate="Selected window<br>Score %{y:.2f}<extra></extra>",
            ))
    fig.update_xaxes(title="Window start (UTC)")
    fig.update_yaxes(title="Anomaly score")
    return _style(fig, height=280)


def feature_percentiles(window: pd.Series, population: pd.DataFrame, features: list[str]) -> go.Figure | None:
    """How extreme each feature of one window is, as a percentile among all flagged windows.

    Percentiles put features with wildly different units (trade count vs
    volatility) on one 0–100 axis, so a single bar chart can compare them.
    """
    rows = []
    for f in features:
        col = population[f].dropna()
        val = window.get(f)
        if col.empty or pd.isna(val):
            continue
        pct = (col < val).mean() * 100 + (col == val).mean() * 50
        rows.append({"feature": FEATURE_LABELS.get(f, f), "pct": pct, "value": val})
    if not rows:
        return None
    d = pd.DataFrame(rows).sort_values("pct")
    fig = go.Figure(go.Bar(
        x=d["pct"], y=d["feature"], orientation="h",
        marker=dict(color=[BLUE if p < 90 else CRITICAL for p in d["pct"]], cornerradius=4),
        text=[human(v) for v in d["value"]], textposition="outside", cliponaxis=False,
        customdata=d["value"],
        hovertemplate="<b>%{y}</b><br>Value %{customdata:,.4g}<br>"
                      "Higher than %{x:.0f}% of flagged windows<extra></extra>",
    ))
    fig.add_vline(x=50, line=dict(color="rgba(128,128,128,0.5)", width=1, dash="dot"))
    fig.update_xaxes(range=[0, 112], title="Percentile among all flagged windows",
                     tickvals=[0, 25, 50, 75, 100])
    fig.update_yaxes(gridcolor="rgba(0,0,0,0)")
    return _style(fig, height=max(200, 40 * len(d) + 50))


SMALL_CLUSTER_SHARE = 0.05


def elbow_curve(elbow: list[dict], chosen_k: int | None) -> go.Figure | None:
    """K-means cost per k from one scoring run, with the chosen k marked."""
    pts = [(int(p["k"]), float(p["cost"])) for p in (elbow or [])
           if isinstance(p, dict) and p.get("k") is not None and p.get("cost") is not None]
    if not pts:
        return None
    pts.sort()
    ks, costs = zip(*pts)
    fig = go.Figure(go.Scatter(x=ks, y=costs, mode="lines+markers", line=dict(color=BLUE, width=2),
                               marker=dict(size=7, color=BLUE),
                               hovertemplate="k = %{x}<br>cost %{y:,.1f}<extra></extra>"))
    if chosen_k is not None and int(chosen_k) in ks:
        c = costs[ks.index(int(chosen_k))]
        fig.add_trace(go.Scatter(x=[int(chosen_k)], y=[c], mode="markers+text", text=[f"chosen k = {int(chosen_k)}"],
                                 textposition="top right", marker=dict(size=14, color=CRITICAL, symbol="circle-open",
                                                                       line=dict(width=3)),
                                 hoverinfo="skip"))
    fig.update_xaxes(title="k (number of clusters)", dtick=1)
    fig.update_yaxes(title="Within-cluster cost")
    return _style(fig)


def cluster_shares(shares: list[float]) -> go.Figure | None:
    """Share of scored windows in each cluster; small clusters drawn in a lighter tone."""
    vals = [float(s) for s in (shares or []) if s is not None]
    if not vals:
        return None
    ids = [f"Cluster {i}" for i in range(len(vals))]
    small = [v < SMALL_CLUSTER_SHARE for v in vals]
    fig = go.Figure(go.Bar(
        x=ids, y=vals, marker_color=[BLUE_LIGHT if s else BLUE for s in small],
        text=[f"{v:.1%}" + (" · small" if s else "") for v, s in zip(vals, small)], textposition="outside",
        hovertemplate="%{x}: %{y:.1%} of windows<extra></extra>"))
    fig.update_yaxes(title="Share of scored windows", tickformat=".0%", range=[0, max(vals) * 1.2])
    return _style(fig)
