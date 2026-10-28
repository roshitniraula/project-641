-- Demo rows for the dashboard. Tables come from sql/01_markets.sql and sql/02_flagged_windows.sql; load those first.
INSERT INTO markets (market_id, condition_id, asset_id, question, category, resolution_date, current_odds, rules_text)
VALUES
('mkt-fed-rate-nov', 'mock-condition-fed', 'mock-asset-fed', 'Will the Fed cut rates by >= 50 bps in Nov?', 'Economics', '2026-11-05 18:00:00', 0.2800, 'Resolves YES if the target federal funds rate range is reduced by at least 50 bps at the November FOMC meeting.'),
('mkt-btc-100k', 'mock-condition-btc', 'mock-asset-btc', 'Will Bitcoin reach $100k before Q4 2026?', 'Crypto', '2026-10-01 00:00:00', 0.6400, 'Resolves YES based on CoinGecko volume-weighted index before October 1, 2026.')
ON DUPLICATE KEY UPDATE question=VALUES(question);

INSERT INTO flagged_windows (market_id, window_start, window_end, anomaly_score, trade_count, volume, z_score_volume)
VALUES
('mkt-fed-rate-nov', '2026-09-28 10:15:00', '2026-09-28 10:30:00', 3.82, 1420, 89400.00, 4.12),
('mkt-btc-100k', '2026-09-28 10:00:00', '2026-09-28 10:15:00', 2.45, 830, 41200.00, 2.31)
ON DUPLICATE KEY UPDATE anomaly_score=VALUES(anomaly_score);
