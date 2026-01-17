# Real World Example: Crypto Information Collection

[中文文档](README_CN.md)

This directory provides a complete real-world scenario example: fetching crypto prices and global market metrics from
CoinGecko and alternative.me, writing normalized metrics to Redis and PostgreSQL, and ingesting the Fear & Greed Index
from alternative.me.

## Directory Contents

Pipeline configuration files are organized by data flow:

| File                 | Description                                       |
| -------------------- | ------------------------------------------------- |
| `global.yaml`               | System configuration (optional overrides)         |
| `coingecko_global.yaml`     | Global crypto metrics (CoinGecko) → Redis + PostgreSQL |
| `alternative_global.yaml`   | Global crypto metrics (alternative.me) → Redis + PostgreSQL |
| `coingecko_prices.yaml`     | BTC/ETH/SOL/BNB + ETH/BTC price collection (CoinGecko) → Redis + PostgreSQL |
| `alternative_prices.yaml`   | BTC/ETH/SOL price collection (alternative.me) → Redis + PostgreSQL |
| `redis_price_alerts.yaml`   | Price alerts from Redis window averages → Telegram     |
| `alternative_fng.yaml`      | Fear & Greed Index → Redis + PostgreSQL           |
| `coingecko_exchanges.yaml`  | Top 10 exchanges metrics → Redis + PostgreSQL     |
| `docker-compose.yml` | Local dependencies (Redis + PostgreSQL)           |
| `schema.sql`         | Database table creation script                    |

## Start Dependencies

```bash
docker compose -f docker-compose.yml up -d
```

## Create Tables

```bash
PGPASSWORD=pipeflow psql -h 127.0.0.1 -U pipeflow -d pipeflow -f schema.sql
```

## Run Pipeline

```bash
cargo run --all-features -- run .
```

## Management API

The management API is enabled on port 8000 and binds to localhost by default.

- Health Check: `http://localhost:8000/health`
- Metrics: `http://localhost:8000/metrics`

> **Security Note:** The API is for internal use only (e.g., Kubernetes probes, local Prometheus).
> If external access is required, use a reverse proxy with authentication.

## Redis Key Conventions

- Latest prices (by coin): `crypto:BTC` / `crypto:ETH` / `crypto:SOL` / `crypto:BNB` (TTL: 120s)
- Global metrics: `crypto:active_cryptocurrencies` / `crypto:bitcoin_dominance` / etc. (TTL: 24h)
- Exchange metrics: `crypto:exchange:<id>:trust_score` / `crypto:exchange:<id>:trade_volume_24h_btc` / `crypto:exchange:<id>:trade_volume_24h_btc_normalized` (TTL: 24h)
- ETH/BTC price: `crypto:ETH/BTC` (TTL: 120s)
- Latest Fear & Greed Index: `crypto:fear_greed_index` (TTL: 6m)

## Database Table Description

- `metrics`: Unified metrics table with `name`/`unit`/`value`, `category` for indicator classification,
  and JSON `tags` for asset metadata (e.g., symbol, pair).
- `system_events`: Stores system-wide events (e.g., startup, errors) with `severity`, `payload`, and `labels`.
- `system_audits`: Logs pipeline operations (source/transform/sink activities) with `status`, `duration`, and `error` details.
- `system_dlq`: Dead Letter Queue for failed messages, preserving `payload` and processing context (`chain_depth`, `correlation_id`).

## Collection Description

- Prices: Fetches BTC/ETH/SOL/BNB and ETH/BTC from CoinGecko every 60 seconds, BTC/ETH/SOL from alternative.me every 60 seconds.
- Global Metrics: Fetches global market data from CoinGecko every 20 minutes and alternative.me every 20 minutes.
- Exchanges: Fetches top 10 exchanges (by trust_score_rank) every 60 minutes.
- Fear & Greed Index: Uses cron `0/20 * * * *` to fetch every 20 minutes.
- Price Alerts: Reads Redis on a fixed interval and computes window averages before alerting.

## Alerts Description

- **FNG Alert**: Checks the Fear & Greed Index and triggers an alert if:
  - Value <= 25 (Extreme Fear)
  - Value >= 75 (Extreme Greed)
- **Price Alerts (BTC/ETH)**: Uses Redis window averages and triggers when thresholds are crossed:
  - BTC: > 95,000 or < 90,000
  - ETH: > 3,300 or < 3,000
- **ETH/BTC Ratio Alert**: Uses Redis window averages and triggers when ETH/BTC crosses thresholds:
  - Ratio < 0.034
  - Ratio > 0.042

## Active Window Configuration

The example configures an active window for notifications in `global.yaml`:

| Parameter         | Value                       | Description                       |
| ----------------- | --------------------------- | --------------------------------- |
| `start`           | `07:00`                     | Window start time                 |
| `end`             | `23:00`                     | Window end time                   |
| `timezone`        | `Asia/Shanghai`             | IANA timezone                     |
| `days`            | `[mon, tue, wed, thu, fri]` | Active days (weekdays only)       |
| `bypass_severity` | `critical`                  | Critical alerts bypass the window |

Notifications outside the window are delayed until the next window start.
Critical alerts are sent immediately regardless of the window.

## Severity Filtering

The `telegram_alert` sink uses `min_severity` to filter notifications:

```yaml
min_severity: warning # Only send warning level and above
```

Severity levels (low to high): `info` → `warning` → `error` → `critical`

Notifications below the threshold are dropped with an info log.

## Environment Variables

| Variable             | Default                                                | Description                 |
| -------------------- | ------------------------------------------------------ | --------------------------- |
| `REDIS_URL`          | `redis://127.0.0.1:6379/0`                             | Redis connection URL        |
| `POSTGRES_URL`       | `postgres://pipeflow:pipeflow@127.0.0.1:5432/pipeflow` | PostgreSQL connection URL   |
| `CG_API_KEY`         | —                                                      | CoinGecko API key           |
| `PRICE_ALERT_INTERVAL` | `60s`                                                | Redis polling interval for price alerts |
| `PRICE_ALERT_WINDOW` | `5m`                                                  | Window size for price alert averages |
| `TELEGRAM_BOT_TOKEN` | —                                                      | Required for alerts         |
| `TELEGRAM_CHAT_ID`   | —                                                      | Telegram chat ID for alerts |

## Variable Syntax Examples

This example demonstrates multiple variable syntaxes:

| Syntax            | Example                                  | Description                        |
| ----------------- | ---------------------------------------- | ---------------------------------- |
| `${VAR:-default}` | `${REDIS_URL:-redis://127.0.0.1:6379/0}` | Config-time env var with default   |
| `$META.field`     | `$META.source_node`                      | Access message metadata at runtime |
| `$VAR`            | `$NOW`, `$TIMESTAMP`                     | Built-in variables                 |
| `$.path`          | `$.data[0].symbol`                       | JSONPath for payload extraction    |
| `{{ }}`           | `crypto:{{ $.name }}`                    | Template interpolation             |
