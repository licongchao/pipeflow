CREATE TABLE IF NOT EXISTS metrics (
  id BIGSERIAL PRIMARY KEY,
  name TEXT NOT NULL,
  unit TEXT NOT NULL,
  value NUMERIC(24, 8) NOT NULL,
  source TEXT NOT NULL,
  crawl_time TIMESTAMPTZ,
  metric_timestamp BIGINT,
  tags JSONB,
  pipeline_source TEXT
);
