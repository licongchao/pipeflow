CREATE TABLE IF NOT EXISTS crypto_prices (
  id BIGSERIAL PRIMARY KEY,
  symbol TEXT NOT NULL,
  name TEXT NOT NULL,
  price_usd NUMERIC(20, 8) NOT NULL,
  volume_24h NUMERIC(24, 8),
  percent_change_1h NUMERIC(10, 4),
  percent_change_24h NUMERIC(10, 4),
  percent_change_7d NUMERIC(10, 4),
  source TEXT NOT NULL,
  fetched_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS fear_greed_daily (
  fng_date DATE PRIMARY KEY,
  value INTEGER NOT NULL,
  value_classification TEXT NOT NULL,
  source TEXT NOT NULL,
  fetched_at TIMESTAMPTZ NOT NULL,
  fng_timestamp BIGINT
);
