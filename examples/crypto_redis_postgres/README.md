# Real World Example: Crypto Information Collection

This directory provides a complete real-world scenario example: using alternative.me to fetch the latest BTC/ETH/SOL
prices and writing them to Redis, while also persisting them to PostgreSQL every 10 seconds; additionally, it fetches
the Fear & Greed Index every hour on the hour, writes it to Redis, and keeps 1 record per day in PostgreSQL data.

## Directory Contents

- `*.yaml`: Main pipeline configuration (split into multiple files), covering collection, persistence,
  and Redis writing for prices and the Fear & Greed Index.
- `docker-compose.yml`: Local dependencies startup for Redis + PostgreSQL.
- `schema.sql`: Table creation script (prices table + fear & greed index table).

## Start Dependencies

```bash
docker compose -f examples/crypto_redis_postgres/docker-compose.yml up -d
```

## Create Tables

```bash
PGPASSWORD=pipeflow psql \
  -h 127.0.0.1 -U pipeflow -d pipeflow \
  -f examples/crypto_redis_postgres/schema.sql
```

## Run Pipeline

```bash
cargo run --all-features -- run examples/crypto_redis_postgres/
```

## Redis Key Conventions

- Latest prices (by coin): `crypto:price:BTC` / `crypto:price:ETH` / `crypto:price:SOL` (TTL: 60s)
- Latest Fear & Greed Index: `crypto:fng:latest` (TTL: 25h)

## Database Table Description

- `crypto_prices`: Inserts a price snapshot every 10 seconds.
- `fear_greed_daily`: Deduplicated by `fng_date` (UPSERT), retaining 1 record per day.

## Collection Description

- Prices: Fetches BTC/ETH/SOL every 10 seconds.
- Fear & Greed Index: Uses cron `0 * * * *` to fetch once every hour on the hour.
