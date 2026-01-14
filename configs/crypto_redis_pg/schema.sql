CREATE TABLE IF NOT EXISTS metrics (
  id BIGSERIAL PRIMARY KEY,
  name TEXT NOT NULL,
  unit TEXT NOT NULL,
  value NUMERIC(24, 8) NOT NULL,
  category TEXT NOT NULL,
  source TEXT NOT NULL,
  crawl_time TIMESTAMPTZ,
  metric_timestamp BIGINT,
  tags JSONB
);

CREATE TABLE IF NOT EXISTS system_events (
  id BIGSERIAL PRIMARY KEY,
  event_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  severity TEXT NOT NULL,
  notify_name TEXT NOT NULL,
  status TEXT NOT NULL,
  message TEXT,
  details JSONB
);

CREATE TABLE IF NOT EXISTS system_dlq (
  id BIGSERIAL PRIMARY KEY,
  event_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  notify_name TEXT,
  severity TEXT,
  payload JSONB NOT NULL,
  error_message TEXT NOT NULL
);
