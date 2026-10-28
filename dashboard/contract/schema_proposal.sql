-- Proposed MySQL schema for the tables the dashboard reads.
-- Owner: Person 2 (sql/). This file is a proposal from the dashboard side:
-- copy it to sql/01_schema.sql once the team agrees, then delete it here.
-- All DATETIME columns hold UTC.

CREATE TABLE IF NOT EXISTS markets (
    market_id      VARCHAR(66)   NOT NULL,           -- Gamma `conditionId` (0x + 64 hex). Same value in Kafka, Cassandra, flagged_windows.
    question       VARCHAR(500)  NOT NULL,           -- Gamma `question`
    category       VARCHAR(100)  NULL,               -- not on Gamma's market object: from event tags or keyword rules
    end_date       DATETIME      NULL,               -- Gamma `endDate`, ISO 'Z' string converted to UTC
    current_odds   DOUBLE        NULL,               -- float(json.loads(outcomePrices)[0]), 0..1
    description    TEXT          NULL,               -- Gamma `description` (the unstructured rules text)
    slug           VARCHAR(255)  NULL,               -- Gamma `events[0].slug`, for polymarket.com/event/<slug>
    volume_total   DOUBLE        NULL,               -- float(Gamma `volume`), which arrives as a string
    updated_at     DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (market_id)
);

CREATE TABLE IF NOT EXISTS flagged_windows (
    id                   BIGINT       NOT NULL AUTO_INCREMENT,
    market_id            VARCHAR(66)  NOT NULL,      -- = markets.market_id
    window_start         DATETIME     NOT NULL,      -- UTC, aligned to the bucket (e.g. :00 :15 :30 :45)
    window_end           DATETIME     NOT NULL,
    anomaly_score        DOUBLE       NOT NULL,      -- distance to nearest centroid; higher = more anomalous
    cluster_id           INT          NULL,
    -- Features: RAW, human-readable values (not the StandardScaler output).
    trade_count          INT          NULL,
    volume_usd           DOUBLE       NULL,
    volume_z             DOUBLE       NULL,
    trade_count_z        DOUBLE       NULL,
    logit_change         DOUBLE       NULL,
    price_volatility     DOUBLE       NULL,
    largest_trade_share  DOUBLE       NULL,          -- 0..1
    wallet_hhi           DOUBLE       NULL,          -- 0..1
    unique_wallets       INT          NULL,
    new_wallet_share     DOUBLE       NULL,          -- 0..1
    buy_imbalance        DOUBLE       NULL,          -- -1..1
    hours_to_resolution  DOUBLE       NULL,
    model_run_id         VARCHAR(64)  NULL,          -- which Spark run produced the row (useful when comparing k)
    flagged_at           DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uq_market_window (market_id, window_start),   -- re-running Spark updates, never duplicates
    KEY idx_score (anomaly_score),
    KEY idx_window_start (window_start)
);
