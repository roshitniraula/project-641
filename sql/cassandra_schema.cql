-- Apply manually (Cassandra has no init mount):
--   docker exec -i <cassandra-container> cqlsh < storage/cassandra_schema.cql
-- Single-node dev: replication_factor 1. Raise it for a real cluster.

CREATE KEYSPACE IF NOT EXISTS polymarket
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE polymarket;

-- Raw trade log. Partition key = market_id, clustered by time (newest first),
-- so "recent trades for a market" is a single-partition, ordered read:
--   SELECT * FROM trades_by_market WHERE market_id = '123' LIMIT 100;
--   ... AND traded_at >= '2026-10-10 00:00:00+0000'
-- record_id (the puller's deterministic hash) is part of the key, so re-inserts
-- from the puller's overlapping scans simply overwrite the same row.
CREATE TABLE IF NOT EXISTS trades_by_market (
  market_id        text,
  traded_at        timestamp,
  record_id        text,
  condition_id     text,
  asset_id         text,
  outcome          text,
  side             text,
  price            decimal,
  size             decimal,
  proxy_wallet     text,
  transaction_hash text,
  collected_at     timestamp,
  valid            boolean,
  error            text,
  raw_trade        text,
  PRIMARY KEY ((market_id), traded_at, record_id)
) WITH CLUSTERING ORDER BY (traded_at DESC, record_id ASC);

-- Order-book snapshots (YES book), one row per market per cycle. Same layout.
CREATE TABLE IF NOT EXISTS snapshots_by_market (
  market_id           text,
  collected_at        timestamp,
  record_id           text,
  batch_id            text,
  condition_id        text,
  asset_id            text,
  outcome             text,
  source_timestamp_ms text,
  best_bid            decimal,
  best_ask            decimal,
  midpoint            decimal,
  spread              decimal,
  valid               boolean,
  error               text,
  raw_book            text,
  PRIMARY KEY ((market_id), collected_at, record_id)
) WITH CLUSTERING ORDER BY (collected_at DESC, record_id ASC);
