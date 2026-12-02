"""MySQL access for the dashboard.

Design goal: the dashboard should not break every time Person 2 renames a
column or Person 3 adds a feature. So instead of hard-coding column names we
*discover* the schema at runtime and map whatever exists onto a small set of
canonical names (see FLAGGED_ALIASES / MARKET_ALIASES). The SQL we then run is
still plain SELECT ... JOIN ... WHERE ... ORDER BY ... LIMIT.

This module deliberately has no Streamlit imports, so it can be unit-tested and
reused from scripts (e.g. the validation write-up).
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone

import pandas as pd
import sqlalchemy as sa
from sqlalchemy.engine import Engine

from config import Settings

# ---------------------------------------------------------------------------
# Canonical name -> accepted column names (first match wins, case-insensitive)
# ---------------------------------------------------------------------------
FLAGGED_ALIASES: dict[str, list[str]] = {
    "window_id": ["id", "window_id", "flag_id", "flagged_window_id"],
    "market_id": ["market_id", "condition_id", "marketid", "market"],
    "window_start": ["window_start", "start_time", "window_start_ts", "start_ts", "bucket_start"],
    "window_end": ["window_end", "end_time", "window_end_ts", "end_ts", "bucket_end"],
    "anomaly_score": ["anomaly_score", "score", "distance", "anomaly_distance", "centroid_distance"],
    "cluster_id": ["cluster_id", "cluster", "kmeans_cluster", "prediction"],
    "flagged_at": ["flagged_at", "created_at", "scored_at", "run_ts", "inserted_at", "detected_at"],
    "features": ["features", "features_json", "feature_vector", "feature_json"],
}

# Feature columns from the Spark job (build plan, Person 3 step 3). All optional.
FEATURE_ALIASES: dict[str, list[str]] = {
    "trade_count": ["trade_count", "num_trades", "n_trades", "trades"],
    "volume": ["volume", "total_volume", "window_volume"],
    "price_volatility": ["price_volatility", "volatility", "price_std", "price_stddev"],
    "largest_trade_share": [
        "largest_trade_share", "largest_trade_concentration", "max_trade_share",
        "largest_trade_pct", "concentration",
    ],
    "unique_wallets": ["unique_wallets", "unique_wallet_count", "wallet_count", "n_wallets"],
    "volume_z": ["volume_z", "z_score_volume", "volume_zscore", "z_volume", "zscore_volume", "volume_z_score"],
    "price_change": ["price_change", "price_delta", "delta_price"],
    "logit_change": ["logit_change", "log_odds_change", "logodds_change"],
    "price_range": ["price_range", "range", "high_low_range"],
    "trade_count_z": ["trade_count_z", "trades_z", "trade_count_zscore", "z_trade_count"],
    "volume_usd": ["volume_usd", "dollar_volume", "usd_volume"],
    "wallet_hhi": ["wallet_hhi", "hhi", "wallet_concentration"],
    "new_wallet_share": ["new_wallet_share", "new_wallet_pct", "new_wallets_share"],
    "buy_imbalance": ["buy_imbalance", "order_imbalance", "flow_imbalance", "buy_sell_imbalance"],
    "hours_to_resolution": ["hours_to_resolution", "hours_to_end", "time_to_resolution_h"],
}

MARKET_ALIASES: dict[str, list[str]] = {
    "market_id": ["market_id", "id", "condition_id"],
    "question": ["question", "title", "name", "market_name"],
    "category": ["category", "tag", "tags", "market_category"],
    "end_date": ["end_date", "resolution_date", "end_date_iso", "close_time", "resolves_at"],
    "current_odds": ["current_odds", "yes_price", "last_price", "odds", "outcome_price", "probability"],
    "description": ["description", "rules_text", "rules", "market_rules", "resolution_rules"],
    "slug": ["slug", "market_slug", "event_slug"],
    "market_volume": ["volume", "volume_total", "total_volume", "volume_num"],
}

FEATURE_LABELS: dict[str, str] = {
    "trade_count": "Trades",
    "volume": "Volume",
    "price_volatility": "Price volatility",
    "largest_trade_share": "Largest-trade share",
    "unique_wallets": "Unique wallets",
    "volume_z": "Volume z-score",
    "price_change": "Price change",
    "logit_change": "Log-odds change",
    "price_range": "Price range",
    "trade_count_z": "Trade-count z-score",
    "volume_usd": "Volume ($)",
    "wallet_hhi": "Wallet concentration (HHI)",
    "new_wallet_share": "New-wallet share",
    "buy_imbalance": "Buy imbalance",
    "hours_to_resolution": "Hours to resolution",
}

REQUIRED_FLAGGED = ("market_id", "window_start", "anomaly_score")


class SchemaError(RuntimeError):
    """The tables exist but don't contain the columns the dashboard needs."""


@dataclass
class TableMap:
    """Which real column backs each canonical name for one table."""

    table: str
    columns: dict[str, str] = field(default_factory=dict)  # canonical -> real
    real_columns: list[str] = field(default_factory=list)
    time_is_datetime: bool = True

    def has(self, canonical: str) -> bool:
        return canonical in self.columns


@dataclass
class Schema:
    flagged: TableMap
    markets: TableMap | None  # None when the markets table doesn't exist yet

    @property
    def feature_columns(self) -> list[str]:
        return [c for c in FEATURE_ALIASES if self.flagged.has(c)]


# ---------------------------------------------------------------------------
# Engine + schema discovery
# ---------------------------------------------------------------------------
def make_engine(settings: Settings) -> Engine:
    # pool_pre_ping survives MySQL restarts (docker compose restart mysql) without
    # the dashboard throwing "MySQL server has gone away".
    return sa.create_engine(settings.database_url, pool_pre_ping=True, pool_recycle=1800)


def _match(real_cols: list[str], aliases: dict[str, list[str]]) -> dict[str, str]:
    lower = {c.lower(): c for c in real_cols}
    found: dict[str, str] = {}
    used: set[str] = set()
    for canonical, candidates in aliases.items():
        for cand in candidates:
            real = lower.get(cand.lower())
            if real and real not in used:
                found[canonical] = real
                used.add(real)
                break
    return found


def discover_schema(engine: Engine, settings: Settings) -> Schema:
    insp = sa.inspect(engine)
    tables = {t.lower(): t for t in insp.get_table_names()}

    flagged_name = tables.get(settings.flagged_table.lower())
    if not flagged_name:
        raise SchemaError(
            f"Table `{settings.flagged_table}` not found in the database. "
            f"Tables present: {sorted(tables.values()) or 'none'}. "
            "Either the Spark job hasn't written results yet, or the table has another "
            "name (set FLAGGED_TABLE)."
        )

    cols = insp.get_columns(flagged_name)
    real = [c["name"] for c in cols]
    mapping = _match(real, {**FLAGGED_ALIASES, **FEATURE_ALIASES})
    missing = [c for c in REQUIRED_FLAGGED if c not in mapping]
    if missing:
        raise SchemaError(
            f"`{flagged_name}` is missing required column(s) {missing}. "
            f"Columns found: {real}. Add an alias in db.FLAGGED_ALIASES if it's just a naming difference."
        )
    start_type = next(c["type"] for c in cols if c["name"] == mapping["window_start"])
    flagged = TableMap(
        table=flagged_name,
        columns=mapping,
        real_columns=real,
        time_is_datetime=isinstance(start_type, (sa.DateTime, sa.Date)),
    )

    markets = None
    markets_name = tables.get(settings.markets_table.lower())
    if markets_name:
        mreal = [c["name"] for c in insp.get_columns(markets_name)]
        mmap = _match(mreal, MARKET_ALIASES)
        if "market_id" in mmap:
            markets = TableMap(table=markets_name, columns=mmap, real_columns=mreal)

    return Schema(flagged=flagged, markets=markets)


# ---------------------------------------------------------------------------
# Queries
# ---------------------------------------------------------------------------
def _q(engine: Engine, name: str) -> str:
    """Quote an identifier for the current dialect (backticks on MySQL)."""
    return engine.dialect.identifier_preparer.quote(name)


def _select_list(engine: Engine, schema: Schema) -> tuple[str, str]:
    """Build the SELECT column list and FROM/JOIN clause with canonical aliases."""
    f = schema.flagged
    parts = [f"f.{_q(engine, real)} AS {_q(engine, canon)}" for canon, real in f.columns.items()]
    from_clause = f"{_q(engine, f.table)} f"
    if schema.markets:
        m = schema.markets
        parts += [
            f"m.{_q(engine, real)} AS {_q(engine, canon)}"
            for canon, real in m.columns.items()
            if canon != "market_id"
        ]
        from_clause += (
            f" LEFT JOIN {_q(engine, m.table)} m"
            f" ON f.{_q(engine, f.columns['market_id'])} = m.{_q(engine, m.columns['market_id'])}"
        )
    return ", ".join(parts), from_clause


def _to_utc(series: pd.Series) -> pd.Series:
    """Datetimes or epoch numbers -> tz-aware UTC timestamps."""
    if pd.api.types.is_numeric_dtype(series):
        unit = "ms" if series.dropna().abs().median() > 1e11 else "s"
        return pd.to_datetime(series, unit=unit, utc=True)
    out = pd.to_datetime(series, utc=True, errors="coerce")
    return out


def _expand_features(df: pd.DataFrame) -> pd.DataFrame:
    """If Spark stored features as a JSON blob, unpack it into columns."""
    if "features" not in df.columns:
        return df

    def parse(v):
        if isinstance(v, dict):
            return v
        if isinstance(v, (str, bytes)) and v:
            try:
                parsed = json.loads(v)
                return parsed if isinstance(parsed, dict) else {}
            except (ValueError, TypeError):
                return {}
        return {}

    blob = pd.DataFrame(df["features"].map(parse).tolist(), index=df.index)
    if "run_id" not in df.columns:
        # The Spark job tags each window with the scoring run that produced it (CONTRACTS §5).
        if "run_id" in blob.columns:
            df["run_id"] = pd.Series([str(v) if v is not None and pd.notna(v) else None for v in blob["run_id"]],
                                     index=df.index, dtype=object)
        else:
            df["run_id"] = None
    if blob.empty:
        return df.drop(columns=["features"])
    rename = _match(list(blob.columns), FEATURE_ALIASES)
    blob = blob[list(rename.values())].rename(columns={v: k for k, v in rename.items()})
    for col in blob.columns:
        if col not in df.columns:  # real columns win over the JSON copy
            df[col] = pd.to_numeric(blob[col], errors="coerce")
    return df.drop(columns=["features"])


def _post_process(df: pd.DataFrame, schema: Schema) -> pd.DataFrame:
    for col in ("window_start", "window_end", "flagged_at", "end_date"):
        if col in df.columns:
            df[col] = _to_utc(df[col])
    df["anomaly_score"] = pd.to_numeric(df["anomaly_score"], errors="coerce")
    df["market_id"] = df["market_id"].astype(str)
    df = _expand_features(df)
    for col in FEATURE_ALIASES:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    if "question" not in df.columns:
        df["question"] = None
    df["question"] = df["question"].fillna(df["market_id"])
    if "category" not in df.columns:
        df["category"] = None
    df["category"] = df["category"].fillna("Uncategorized").astype(str)
    # Stable across Spark re-runs: score_windows_local.py deletes and re-inserts a
    # market's windows each run, so the auto-increment id changes but
    # (market_id, window_start) does not. Reviews are keyed on this.
    df["window_key"] = df["market_id"] + "|" + df["window_start"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    return df


def fetch_flagged(
    engine: Engine,
    schema: Schema,
    *,
    since: datetime | None = None,
    min_score: float | None = None,
    market_id: str | None = None,
    limit: int = 20000,
) -> pd.DataFrame:
    """Flagged windows joined to market metadata, highest anomaly score first."""
    f = schema.flagged
    select, from_clause = _select_list(engine, schema)
    where, params = [], {"limit": int(limit)}

    if min_score is not None:
        where.append(f"f.{_q(engine, f.columns['anomaly_score'])} >= :min_score")
        params["min_score"] = float(min_score)
    if market_id is not None:
        where.append(f"f.{_q(engine, f.columns['market_id'])} = :market_id")
        params["market_id"] = str(market_id)
    if since is not None and f.time_is_datetime:
        # Stored as naive UTC DATETIME (the convention we're asking Person 3 to use).
        where.append(f"f.{_q(engine, f.columns['window_start'])} >= :since")
        params["since"] = since.astimezone(timezone.utc).replace(tzinfo=None)

    sql = f"SELECT {select} FROM {from_clause}"
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += f" ORDER BY f.{_q(engine, f.columns['anomaly_score'])} DESC LIMIT :limit"

    with engine.connect() as conn:
        df = pd.read_sql(sa.text(sql), conn, params=params)

    df = _post_process(df, schema)
    if since is not None and not f.time_is_datetime:  # epoch columns: filter after converting
        df = df[df["window_start"] >= pd.Timestamp(since).tz_convert("UTC")]
    return df.reset_index(drop=True)


def fetch_market(engine: Engine, schema: Schema, market_id: str) -> dict | None:
    """One row of market metadata (question, rules text, odds ...) or None."""
    if not schema.markets:
        return None
    m = schema.markets
    cols = ", ".join(f"{_q(engine, real)} AS {_q(engine, canon)}" for canon, real in m.columns.items())
    sql = f"SELECT {cols} FROM {_q(engine, m.table)} WHERE {_q(engine, m.columns['market_id'])} = :mid LIMIT 1"
    with engine.connect() as conn:
        row = conn.execute(sa.text(sql), {"mid": str(market_id)}).mappings().first()
    return dict(row) if row else None


def table_stats(engine: Engine, schema: Schema | None, settings: Settings) -> list[dict]:
    """Row counts + freshness per table, for the pipeline health page."""
    insp = sa.inspect(engine)
    stats = []
    for name in insp.get_table_names():
        with engine.connect() as conn:
            n = conn.execute(sa.text(f"SELECT COUNT(*) FROM {_q(engine, name)}")).scalar()
            latest = None
            if schema and name == schema.flagged.table:
                col = schema.flagged.columns.get("flagged_at") or schema.flagged.columns["window_start"]
                latest = conn.execute(sa.text(f"SELECT MAX({_q(engine, col)}) FROM {_q(engine, name)}")).scalar()
            elif name.lower() == settings.model_runs_table.lower():
                latest = conn.execute(sa.text(f"SELECT MAX(started_at) FROM {_q(engine, name)}")).scalar()
        stats.append({"table": name, "rows": int(n or 0), "latest": latest})
    return stats


# ---------------------------------------------------------------------------
# Scoring runs (model_runs, CONTRACTS §5: written by spark-jobs/, read here)
# ---------------------------------------------------------------------------
MODEL_RUN_COLUMNS: list[str] = [
    "run_id", "started_at", "finished_at", "status", "engine", "spark_app_id",
    "window_minutes", "hours_scored", "period_start", "period_end", "k", "k_source",
    "elbow", "cluster_shares", "threshold", "markets_scored", "windows_scored",
    "windows_flagged", "model_path", "features_path", "error",
]


def _parse_json(v):
    """MySQL JSON comes back as str; SQLite as str; a driver may already give a list."""
    if isinstance(v, (list, dict)):
        return v
    if isinstance(v, (str, bytes)) and v:
        try:
            return json.loads(v)
        except (ValueError, TypeError):
            return None
    return None


def fetch_model_runs(engine: Engine, settings: Settings, limit: int = 50) -> pd.DataFrame:
    """Newest scoring runs first, with `elbow` and `cluster_shares` parsed from JSON.

    Returns an empty frame with the CONTRACTS §5 columns when the table doesn't exist
    yet (before mysql-migrate has run), so pages can show an empty state."""
    tables = {t.lower(): t for t in sa.inspect(engine).get_table_names()}
    name = tables.get(settings.model_runs_table.lower())
    if not name:
        return pd.DataFrame(columns=MODEL_RUN_COLUMNS)
    real = {c["name"].lower(): c["name"] for c in sa.inspect(engine).get_columns(name)}
    cols = ", ".join(f"{_q(engine, real[c])} AS {_q(engine, c)}" for c in MODEL_RUN_COLUMNS if c in real)
    sql = (f"SELECT {cols} FROM {_q(engine, name)} "
           f"ORDER BY {_q(engine, real.get('started_at', 'started_at'))} DESC LIMIT :limit")
    with engine.connect() as conn:
        df = pd.read_sql(sa.text(sql), conn, params={"limit": int(limit)})
    for c in MODEL_RUN_COLUMNS:
        if c not in df.columns:
            df[c] = None
    df = df[MODEL_RUN_COLUMNS]
    for c in ("started_at", "finished_at", "period_start", "period_end"):
        df[c] = pd.to_datetime(df[c], utc=True, errors="coerce")
    for c in ("elbow", "cluster_shares"):
        df[c] = df[c].map(_parse_json).astype(object)
    df["run_id"] = df["run_id"].astype(str)
    return df.reset_index(drop=True)


# ---------------------------------------------------------------------------
# Validation reviews (dashboard-owned table, used for the validation write-up)
# ---------------------------------------------------------------------------
_meta = sa.MetaData()


def reviews_table(settings: Settings) -> sa.Table:
    name = settings.reviews_table
    if name in _meta.tables:
        return _meta.tables[name]
    return sa.Table(
        name,
        _meta,
        sa.Column("window_key", sa.String(255), primary_key=True),
        sa.Column("market_id", sa.String(255), nullable=False),
        sa.Column("verdict", sa.String(20), nullable=False),  # plausible | false_positive | unsure
        sa.Column("news_link", sa.String(1000)),
        sa.Column("note", sa.Text),
        sa.Column("reviewer", sa.String(100)),
        sa.Column("reviewed_at", sa.DateTime, nullable=False),
    )


def ensure_reviews_table(engine: Engine, settings: Settings) -> None:
    reviews_table(settings).create(engine, checkfirst=True)


def fetch_reviews(engine: Engine, settings: Settings) -> pd.DataFrame:
    ensure_reviews_table(engine, settings)
    with engine.connect() as conn:
        df = pd.read_sql(sa.select(reviews_table(settings)), conn)
    if not df.empty:
        df["reviewed_at"] = _to_utc(df["reviewed_at"])
    return df


def save_review(
    engine: Engine,
    settings: Settings,
    *,
    window_key: str,
    market_id: str,
    verdict: str,
    note: str = "",
    news_link: str = "",
    reviewer: str = "",
) -> None:
    """Upsert one review. Delete+insert keeps it portable across MySQL/SQLite."""
    t = reviews_table(settings)
    ensure_reviews_table(engine, settings)
    with engine.begin() as conn:
        conn.execute(sa.delete(t).where(t.c.window_key == window_key))
        conn.execute(
            sa.insert(t).values(
                window_key=window_key,
                market_id=market_id,
                verdict=verdict,
                note=note or None,
                news_link=news_link or None,
                reviewer=reviewer or None,
                reviewed_at=datetime.now(timezone.utc).replace(tzinfo=None),
            )
        )
