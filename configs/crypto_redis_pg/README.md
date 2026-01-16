# Real World Example: Crypto Information Collection

[中文文档](README_CN.md)

This directory provides a complete real-world scenario example: using alternative.me to fetch the latest BTC/ETH/SOL
prices and writing them to Redis, while also persisting normalized metrics to PostgreSQL; additionally, it fetches
the Fear & Greed Index, writes it to Redis, and stores it as a metric record.

## Directory Contents

Pipeline configuration files are organized by data flow:

| File                 | Description                                       |
| -------------------- | ------------------------------------------------- |
| `global.yaml`        | System configuration (optional overrides)         |
| `global_crypto.yaml` | Global crypto metrics → Redis + PostgreSQL        |
| `crypto_prices.yaml` | BTC/ETH/SOL price collection → Redis + PostgreSQL |
| `fng.yaml`           | Fear & Greed Index → Redis + PostgreSQL           |
| `ratio.yaml`         | ETH/BTC ratio calculation → Redis + PostgreSQL    |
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

- Latest prices (by coin): `crypto:BTC` / `crypto:ETH` / `crypto:SOL` (TTL: 120s)
- Global metrics: `crypto:active_cryptocurrencies` / `crypto:bitcoin_dominance` / etc. (TTL: 24h)
- ETH/BTC ratio: `crypto:ETH/BTC` (TTL: 120s)
- Latest Fear & Greed Index: `crypto:fear_greed_index` (TTL: 6m)

## Database Table Description

- `metrics`: Unified metrics table with `name`/`unit`/`value`, `category` for indicator classification,
  and JSON `tags` for asset metadata (e.g., symbol, pair).
- `system_events`: Stores system-wide events (e.g., startup, errors) with `severity`, `payload`, and `labels`.
- `system_audits`: Logs pipeline operations (source/transform/sink activities) with `status`, `duration`, and `error` details.
- `system_dlq`: Dead Letter Queue for failed messages, preserving `payload` and processing context (`chain_depth`, `correlation_id`).

## Collection Description

- Prices: Fetches BTC/ETH/SOL every 60 seconds.
- Global Metrics: Fetches global market data (Active Coins/Markets, Dominance, etc.) every 60 minutes.
- Fear & Greed Index: Uses cron `0/20 * * * *` to fetch every 20 minutes.
- ETH/BTC Ratio: Calculated from Redis prices every 60 seconds.

## Alerts Description

- **FNG Alert**: Checks the Fear & Greed Index and triggers an alert if:
  - Value <= 25 (Extreme Fear)
  - Value >= 75 (Extreme Greed)
- **ETH/BTC Ratio Alert**: Calculates the ETH/BTC price ratio and triggers an alert if:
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
