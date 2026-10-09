CREATE TABLE IF NOT EXISTS markets (
    market_id VARCHAR(64) PRIMARY KEY,
    question VARCHAR(255) NOT NULL,
    category VARCHAR(64),
    resolution_date DATETIME,
    current_odds DECIMAL(5, 4),
    rules_text TEXT
);

CREATE TABLE IF NOT EXISTS flagged_windows (
    id INT AUTO_INCREMENT PRIMARY KEY,
    market_id VARCHAR(64) NOT NULL,
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL,
    anomaly_score FLOAT NOT NULL,
    trade_count INT,
    volume DECIMAL(12, 2),
    z_score_volume FLOAT,
    FOREIGN KEY (market_id) REFERENCES markets(market_id)
);

INSERT INTO markets (market_id, question, category, resolution_date, current_odds, rules_text)
VALUES 
('mkt-fed-rate-nov', 'Will the Fed cut rates by >= 50 bps in Nov?', 'Economics', '2026-11-05 18:00:00', 0.2800, 'Resolves YES if the target federal funds rate range is reduced by at least 50 bps at the November FOMC meeting.'),
('mkt-btc-100k', 'Will Bitcoin reach $100k before Q4 2026?', 'Crypto', '2026-10-01 00:00:00', 0.6400, 'Resolves YES based on CoinGecko volume-weighted index before October 1, 2026.')
ON DUPLICATE KEY UPDATE question=VALUES(question);

INSERT INTO flagged_windows (market_id, window_start, window_end, anomaly_score, trade_count, volume, z_score_volume)
VALUES 
('mkt-fed-rate-nov', '2026-09-28 10:15:00', '2026-09-28 10:30:00', 3.82, 1420, 89400.00, 4.12),
('mkt-btc-100k', '2026-09-28 10:00:00', '2026-09-28 10:15:00', 2.45, 830, 41200.00, 2.31);
