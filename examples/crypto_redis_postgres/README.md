# Real World Example: Crypto Information Collection

This directory provides a complete real-world scenario example: using alternative.me to fetch the latest BTC/ETH/SOL
prices and writing them to Redis, while also persisting normalized metrics to PostgreSQL; additionally, it fetches
the Fear & Greed Index, writes it to Redis, and stores it as a metric record.

## Directory Contents

Pipeline configuration files are organized by data flow:

| File                 | Description                                       |
| -------------------- | ------------------------------------------------- |
| `global.yaml`        | System configuration (optional overrides)         |
| `crypto_prices.yaml` | BTC/ETH/SOL price collection → Redis + PostgreSQL |
| `fng.yaml`           | Fear & Greed Index → Redis + PostgreSQL           |
| `ratio.yaml`         | ETH/BTC ratio calculation → Redis + PostgreSQL    |
| `docker-compose.yml` | Local dependencies (Redis + PostgreSQL)           |
| `schema.sql`         | Database table creation script                    |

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

- Latest prices (by coin): `crypto:price:BTC` / `crypto:price:ETH` / `crypto:price:SOL` (TTL: 120s)
- ETH/BTC ratio: `crypto:price:ETH/BTC` (TTL: 120s)
- Latest Fear & Greed Index: `crypto:fng:latest` (TTL: 6m)

## Database Table Description

- `metrics`: Unified metrics table with `name`/`unit`/`value` and JSON `tags` for asset metadata (e.g., symbol, pair).

## Collection Description

- Prices: Fetches BTC/ETH/SOL every 60 seconds.
- Fear & Greed Index: Uses cron `*/3 * * * *` to fetch every 3 minutes.
- ETH/BTC Ratio: Calculated from Redis prices every 60 seconds.

## Alerts Description

- **FNG Alert**: Checks the Fear & Greed Index and triggers an alert if:
  - Value <= 25 (Extreme Fear)
  - Value >= 75 (Extreme Greed)
- **ETH/BTC Ratio Alert**: Calculates the ETH/BTC price ratio and triggers an alert if:
  - Ratio < 0.034
  - Ratio > 0.042

## Environment Variables

To use the alerting features, you must set the following environment variables:

- `TELEGRAM_BOT_TOKEN`: Not required for the basic pipeline, but needed if alerts are enabled.
- `TELEGRAM_CHAT_ID`: The chat ID to send alerts to.
