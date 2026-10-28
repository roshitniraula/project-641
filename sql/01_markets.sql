-- Auto-run by the MySQL container on first start of an empty volume (docker-entrypoint-initdb.d).
-- If MYSQL_DATABASE in .env is not 'polymarket', change the database name here and in 02_flagged_windows.sql.
CREATE DATABASE IF NOT EXISTS polymarket CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE polymarket;

-- One row per tracked market. Metadata comes from the Gamma API / registry;
-- current_odds is the YES-book midpoint, refreshed from valid snapshots.
CREATE TABLE IF NOT EXISTS markets (
  market_id       VARCHAR(32)   NOT NULL,
  condition_id    VARCHAR(100)  NOT NULL,
  asset_id        VARCHAR(100)  NOT NULL,            -- YES token id (very long integer, kept as text)
  outcome         VARCHAR(50)   NOT NULL DEFAULT 'Yes',
  question        TEXT          NULL,
  slug            VARCHAR(255)  NULL,
  category        VARCHAR(100)  NULL,                -- Gamma category if present, else first event tag (see sql/README.md, open item)
  tags            JSON          NULL,
  event_id        VARCHAR(32)   NULL,
  event_title     VARCHAR(500)  NULL,
  status          VARCHAR(16)   NOT NULL DEFAULT 'active',   -- active | stopped
  resolution_date DATETIME      NULL,                -- UTC
  current_odds    DECIMAL(10,8) NULL,                -- YES midpoint, 0..1
  best_bid        DECIMAL(10,8) NULL,
  best_ask        DECIMAL(10,8) NULL,
  odds_updated_at DATETIME(3)   NULL,                -- UTC, time of the snapshot behind current_odds
  rules_text      MEDIUMTEXT    NULL,                -- unstructured: the market's rules / resolution text (Gamma description)
  updated_at      TIMESTAMP     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (market_id),
  UNIQUE KEY uq_markets_condition (condition_id),
  KEY idx_markets_category (category),
  KEY idx_markets_resolution (resolution_date),
  KEY idx_markets_status (status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
