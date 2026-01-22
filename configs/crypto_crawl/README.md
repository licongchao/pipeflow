# Real World Example: Crypto Crawl

[中文文档](README_CN.md)

CoinGecko, alternative.me, and CoinMarketCap, writing normalized metrics to Redis and PostgreSQL,
and ingesting the Fear & Greed Index.

## Directory Contents

Pipeline configuration files are organized by data flow:

| File                       | Description                                                                     |
| -------------------------- | ------------------------------------------------------------------------------- |
| `global.yaml`              | System configuration (optional overrides)                                       |
| `coingecko_global.yaml`    | Global crypto metrics (CoinGecko) → Redis + PostgreSQL                          |
| `alternative_global.yaml`  | Global crypto metrics (alternative.me) → Redis + PostgreSQL                     |
| `cmc_global.yaml`          | Global crypto metrics (CoinMarketCap) → Redis + PostgreSQL                      |
| `coingecko_prices.yaml`    | BTC/ETH/SOL/BNB + ETH/BTC price collection (CoinGecko) → Redis + PostgreSQL     |
| `alternative_prices.yaml`  | BTC/ETH/SOL/BNB price collection (alternative.me) → Redis + PostgreSQL          |
| `cmc_prices.yaml`          | BTC/ETH/SOL/BNB + ETH/BTC price collection (CoinMarketCap) → Redis + PostgreSQL |
| `alternative_fng.yaml`     | Fear & Greed Index (alternative.me) → Redis + PostgreSQL                        |
| `cmc_fng.yaml`             | Fear & Greed Index (CoinMarketCap) → Redis + PostgreSQL                         |
| `coingecko_exchanges.yaml` | Top 10 exchanges metrics (CoinGecko) → Redis + PostgreSQL                       |
| `coingecko_alerts.yaml`    | Price alerts from Redis thresholds (CoinGecko) → Telegram                       |
| `alternative_alerts.yaml`  | FNG alert from Redis thresholds (alternative.me) → Telegram                     |

| `docker-compose.yml` | Local dependencies (Redis + PostgreSQL) |
| `schema.sql` | Database table creation script |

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

The management API is enabled on port 8000 and binds to `0.0.0.0` in this example.

- Health Check: `http://localhost:8000/health`
- Metrics: `http://localhost:8000/metrics`

> **Security Note:** The API is for internal use only (e.g., Kubernetes probes, local Prometheus).
> If external access is required, use a reverse proxy with authentication.

## Redis Key Conventions

Redis keys follow `{{ $.category }}:{{ $.unit }}:{{ $.name }}:{{ $.source }}` and TTL inherits from the source `ttl`
(defaults to `24h` if unset). Examples:

- `crypto_price:USD:btc:coingecko`
- `crypto_market:USD:total_market_cap:coingecko`
- `crypto_market:score:fng:alternativeme`

## Database Table Description

- `metrics`: Unified metrics table with `name`/`unit`/`value`, `category` for indicator classification,
  and JSON `tags` for asset metadata (e.g., symbol, pair).
- `system_events`: Stores system-wide events (e.g., startup, errors) with `severity`, `payload`, and `labels`.
- `system_audits`: Logs pipeline operations (source/transform/sink activities) with `status`, `duration`, and `error` details.
- `system_dlq`: Dead Letter Queue for failed messages, preserving `payload` and processing context (`chain_depth`, `correlation_id`).

## Collection Description

- Prices: CoinGecko, alternative.me, and CoinMarketCap use cron `*/10 7-23 * * *` (every 10 minutes from 07:00-23:00).
- Global Metrics: CoinGecko, alternative.me, and CoinMarketCap use `1 0,9 * * *` (00:01 and 09:01 daily).
- Exchanges: CoinGecko top 10 exchanges use `1 0,9 * * *`.
- Fear & Greed Index: alternative.me and CoinMarketCap use `1 0,9 * * *`.

- Price Alerts: Reads Redis every 60s and checks thresholds (no rolling window).

## Alerts Description

- **FNG Alert**: Checks the Fear & Greed Index and triggers an alert if:
  - Value <= 25 (Extreme Fear)
  - Value >= 75 (Extreme Greed)
- **Price Alerts (BTC/USD, ETH/USD)**: Triggers when thresholds are crossed:
  - BTC: > 95,000 or < 87,000
  - ETH: > 3,300 or < 3,000
- **ETH/BTC Ratio Alert**: Triggers when ETH/BTC crosses thresholds:
  - Ratio < 0.032
  - Ratio > 0.036
- **BNB/BTC Ratio Alert**: Triggers when BNB/BTC crosses thresholds:
  - Ratio < 0.0094
  - Ratio > 0.0102

## Active Window Configuration

The example configures an active window for notifications in `global.yaml`:

| Parameter         | Value                                 | Description                       |
| ----------------- | ------------------------------------- | --------------------------------- |
| `start`           | `07:00`                               | Window start time                 |
| `end`             | `23:00`                               | Window end time                   |
| `timezone`        | `Asia/Shanghai`                       | IANA timezone                     |
| `days`            | `[mon, tue, wed, thu, fri, sat, sun]` | Active days (all week)            |
| `bypass_severity` | `critical`                            | Critical alerts bypass the window |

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
| `CMC_API_KEY`        | —                                                      | CoinMarketCap API key       |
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
