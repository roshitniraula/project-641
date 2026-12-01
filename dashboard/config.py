"""Runtime configuration, read once from environment variables.

Every setting has a default that works inside the team's docker-compose network
(service names `mysql`, `cassandra`, `kafka`). When running Streamlit directly on
the VM instead of in a container, export MYSQL_HOST=localhost etc., or put them
in a `.env` file at the repo root (docker compose reads it automatically).
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import quote_plus


def _env(name: str, default: str) -> str:
    value = os.getenv(name)
    return value if value not in (None, "") else default


def _env_any(names: tuple[str, ...], default: str) -> str:
    """First of several env var names that is set. The team .env and docker-compose.yml
    use KAFKA_BOOTSTRAP_SERVERS / KAFKA_TOPIC_TRADES; the dashboard's own names still work."""
    return next((v for v in (os.getenv(n) for n in names) if v not in (None, "")), default)


@dataclass(frozen=True)
class Settings:
    # --- MySQL (flagged results + market metadata, owned by Person 2 / 3) ---
    mysql_host: str = field(default_factory=lambda: _env("MYSQL_HOST", "mysql"))
    mysql_port: int = field(default_factory=lambda: int(_env("MYSQL_PORT", "3306")))
    mysql_user: str = field(default_factory=lambda: _env("MYSQL_USER", "app"))
    mysql_password: str = field(default_factory=lambda: _env("MYSQL_PASSWORD", "apppass"))
    mysql_database: str = field(default_factory=lambda: _env("MYSQL_DATABASE", "polymarket"))
    # Full SQLAlchemy URL override, e.g. sqlite:///dev.db for offline work/tests.
    database_url_override: str = field(default_factory=lambda: _env("DATABASE_URL", ""))

    # Table names, in case Person 2 names them differently from the build plan.
    flagged_table: str = field(default_factory=lambda: _env("FLAGGED_TABLE", "flagged_windows"))
    markets_table: str = field(default_factory=lambda: _env("MARKETS_TABLE", "markets"))
    reviews_table: str = field(default_factory=lambda: _env("REVIEWS_TABLE", "dashboard_reviews"))
    # One row per Spark scoring run (CONTRACTS §5), written by spark-jobs/.
    model_runs_table: str = field(default_factory=lambda: _env("MODEL_RUNS_TABLE", "model_runs"))

    # --- Cassandra (raw trades, used only for the end-to-end trace) ---
    cassandra_host: str = field(default_factory=lambda: _env("CASSANDRA_HOST", "cassandra"))
    cassandra_port: int = field(default_factory=lambda: int(_env("CASSANDRA_PORT", "9042")))
    cassandra_keyspace: str = field(default_factory=lambda: _env("CASSANDRA_KEYSPACE", "polymarket"))
    cassandra_table: str = field(default_factory=lambda: _env("CASSANDRA_TABLE", "trades_by_market"))

    # --- Kafka (used only for the pipeline health check) ---
    # kafka:29092 is the INTERNAL listener; kafka:9092 advertises localhost, which fails inside a container.
    kafka_bootstrap: str = field(default_factory=lambda: _env_any(
        ("KAFKA_BOOTSTRAP", "KAFKA_BOOTSTRAP_SERVERS"), "kafka:29092"))
    kafka_topic: str = field(default_factory=lambda: _env_any(
        ("KAFKA_TOPIC", "KAFKA_TOPIC_TRADES"), "polymarket-trades"))

    # The 3 topics the consumer reads (CONTRACTS), for the consumer-lag probe.
    kafka_topics: tuple[str, ...] = field(default_factory=lambda: (
        _env_any(("KAFKA_TOPIC", "KAFKA_TOPIC_TRADES"), "polymarket-trades"),
        _env("KAFKA_TOPIC_SNAPSHOTS", "polymarket-snapshots"),
        _env("KAFKA_TOPIC_MARKETS", "polymarket-markets"),
    ))
    kafka_consumer_group: str = field(default_factory=lambda: _env("KAFKA_CONSUMER_GROUP", "polymarket-sink"))

    # --- Hadoop (opt-in `hadoop` Compose profile); absent on the default 7 GB stack ---
    webhdfs_url: str = field(default_factory=lambda: _env("WEBHDFS_URL", "http://namenode:9870"))
    yarn_rm_url: str = field(default_factory=lambda: _env("YARN_RM_URL", "http://resourcemanager:8088"))

    # --- Scheduled scoring (S3); a run older than 2x this is stale on the health page ---
    scorer_interval_minutes: int = field(default_factory=lambda: int(_env("SCORER_INTERVAL_MINUTES", "15")))

    # --- Puller outbox (stage 0 on the health page); relative paths are from the repo root ---
    data_dir: str = field(default_factory=lambda: _env("DATA_DIR", "data"))

    # --- Dashboard behaviour ---
    cache_ttl_seconds: int = field(default_factory=lambda: int(_env("DASH_CACHE_TTL", "30")))
    max_rows: int = field(default_factory=lambda: int(_env("DASH_MAX_ROWS", "20000")))

    @property
    def database_url(self) -> str:
        if self.database_url_override:
            return self.database_url_override
        return (
            f"mysql+pymysql://{quote_plus(self.mysql_user)}:{quote_plus(self.mysql_password)}"
            f"@{self.mysql_host}:{self.mysql_port}/{self.mysql_database}?charset=utf8mb4"
        )

    @property
    def data_path(self) -> Path:
        p = Path(self.data_dir)
        return p if p.is_absolute() else Path(__file__).resolve().parent.parent / p

    @property
    def database_label(self) -> str:
        """Connection description that is safe to show on screen (no password)."""
        if self.database_url_override:
            return self.database_url_override.split("@")[-1]
        return f"{self.mysql_user}@{self.mysql_host}:{self.mysql_port}/{self.mysql_database}"


settings = Settings()
