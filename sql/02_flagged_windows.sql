USE polymarket;

-- Anomalous time windows. Written by spark-jobs/, read by dashboard/.
-- The UNIQUE key makes Spark re-runs idempotent (upsert on the same window).
CREATE TABLE IF NOT EXISTS flagged_windows (
  id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  market_id     VARCHAR(32)  NOT NULL,
  window_start  DATETIME(3)  NOT NULL,   -- UTC
  window_end    DATETIME(3)  NOT NULL,   -- UTC
  anomaly_score DOUBLE       NOT NULL,
  features      JSON         NULL,       -- e.g. {"trade_count": 42, "volume": 1200.5, "price_move": 0.07}
  created_at    TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uq_flagged_window (market_id, window_start, window_end),
  KEY idx_flagged_score (anomaly_score),
  KEY idx_flagged_start (window_start),
  CONSTRAINT fk_flagged_market FOREIGN KEY (market_id) REFERENCES markets (market_id) ON DELETE CASCADE,
  CONSTRAINT chk_window_order CHECK (window_end > window_start)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
