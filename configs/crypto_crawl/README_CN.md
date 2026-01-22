# 真实案例: Crypto Crawl

[English](README.md)

本目录提供了一个完整的真实场景示例：通过 CoinGecko、alternative.me 和 CoinMarketCap 获取价格与全球市场指标，
将归一化指标写入 Redis 与 PostgreSQL，采集恐惧与贪婪指数。

## 目录内容

管道配置文件按数据流组织：

| 文件                       | 描述                                                                    |
| -------------------------- | ----------------------------------------------------------------------- |
| `global.yaml`              | 系统配置 (可选覆盖)                                                     |
| `coingecko_global.yaml`    | 全球加密货币指标 (CoinGecko) → Redis + PostgreSQL                       |
| `alternative_global.yaml`  | 全球加密货币指标 (alternative.me) → Redis + PostgreSQL                  |
| `cmc_global.yaml`          | 全球加密货币指标 (CoinMarketCap) → Redis + PostgreSQL                   |
| `coingecko_prices.yaml`    | BTC/ETH/SOL/BNB + ETH/BTC 价格采集 (CoinGecko) → Redis + PostgreSQL     |
| `alternative_prices.yaml`  | BTC/ETH/SOL/BNB 价格采集 (alternative.me) → Redis + PostgreSQL          |
| `cmc_prices.yaml`          | BTC/ETH/SOL/BNB + ETH/BTC 价格采集 (CoinMarketCap) → Redis + PostgreSQL |
| `alternative_fng.yaml`     | 恐惧与贪婪指数 (alternative.me) → Redis + PostgreSQL                    |
| `cmc_fng.yaml`             | 恐惧与贪婪指数 (CoinMarketCap) → Redis + PostgreSQL                     |
| `coingecko_exchanges.yaml` | Top 10 交易所指标 (CoinGecko) → Redis + PostgreSQL                      |
| `coingecko_alerts.yaml`    | 价格阈值告警（Redis）→ Telegram                                         |
| `alternative_alerts.yaml`  | FNG 阈值告警（Redis）→ Telegram                                         |

| `docker-compose.yml` | 本地依赖 (Redis + PostgreSQL) |
| `schema.sql` | 数据库建表脚本 |

## 启动依赖

```bash
docker compose -f docker-compose.yml up -d
```

## 创建表

```bash
PGPASSWORD=pipeflow psql -h 127.0.0.1 -U pipeflow -d pipeflow -f schema.sql
```

## 运行管道

```bash
cargo run --all-features -- run .
```

## 管理 API (Management API)

管理 API 已启用，监听端口 8000，示例中绑定到 `0.0.0.0`（如需仅本地访问，请改为 `127.0.0.1`）。

- 健康检查: `http://localhost:8000/health`
- 指标监控: `http://localhost:8000/metrics`

> **安全说明:** API 仅供内部使用（如 Kubernetes 探针、本地 Prometheus）。
> 如需外部访问，请使用带认证的反向代理。

## Redis 键命名约定

Redis 键格式为 `{{ $.category }}:{{ $.unit }}:{{ $.name }}:{{ $.source }}`，TTL 继承自 source 的 `ttl`
（未设置时默认为 `24h`）。例如：

- `crypto_price:USD:btc:coingecko`
- `crypto_market:USD:total_market_cap:coingecko`
- `crypto_market:score:fng:alternativeme`

## 数据库表说明

- `metrics`: 统一指标表，包含 `name`/`unit`/`value`，用于指标分类的 `category`，以及用于资产元数据（例如 symbol, pair）的 JSON `tags`。
- `system_events`: 存储系统级事件（例如启动、错误），包含 `severity`、`payload` 和 `labels`。
- `system_audits`: 记录管道操作（Source/Transform/Sink 活动），包含 `status`、`duration` 和 `error` 详情。
- `system_dlq`: 死信队列 (Dead Letter Queue) 用于存储失败消息，保留 `payload` 和处理上下文 (`chain_depth`, `correlation_id`)。

## 采集说明

- 价格: CoinGecko、alternative.me、CoinMarketCap 使用 cron `*/10 7-23 * * *`（每日 07:00-23:00 每 10 分钟）。
- 全球指标: CoinGecko、alternative.me、CoinMarketCap 使用 `1 0,9 * * *`（每日 00:01 与 09:01）。
- 交易所: CoinGecko Top 10 交易所使用 `1 0,9 * * *`。
- 恐惧与贪婪指数: alternative.me、CoinMarketCap 使用 `1 0,9 * * *`。

- 价格告警: 每 60s 读取 Redis，直接阈值判断（无窗口均值）。

## 告警说明

- **FNG 告警**: 检查恐惧与贪婪指数，并在以下情况下触发告警：
  - 值 <= 25 (极度恐惧)
  - 值 >= 75 (极度贪婪)
- **价格告警 (BTC/USD、ETH/USD)**: 在以下情况下触发告警：
  - BTC: > 95,000 或 < 87,000
  - ETH: > 3,300 或 < 3,000
- **ETH/BTC 比率告警**: 在以下情况下触发告警：
  - 比率 < 0.032
  - 比率 > 0.036
- **BNB/BTC 比率告警**: 在以下情况下触发告警：
  - 比率 < 0.0094
  - 比率 > 0.0102

## 活动窗口配置

示例在 `global.yaml` 中配置了通知的活动窗口：

| 参数              | 值                                    | 描述                         |
| ----------------- | ------------------------------------- | ---------------------------- |
| `start`           | `07:00`                               | 窗口开始时间                 |
| `end`             | `23:00`                               | 窗口结束时间                 |
| `timezone`        | `Asia/Shanghai`                       | IANA 时区                    |
| `days`            | `[mon, tue, wed, thu, fri, sat, sun]` | 活动日 (全周)                |
| `bypass_severity` | `critical`                            | 严重告警 (Critical) 绕过窗口 |

窗口外的通知将延迟到下一个窗口开始时发送。
无论窗口如何，严重告警都会立即发送。

## 严重性 (Severity) 过滤

`telegram_alert` Sink 使用 `min_severity` 过滤通知：

```yaml
min_severity: warning # 仅发送 warning 及以上级别
```

严重性级别 (从低到高): `info` → `warning` → `error` → `critical`

低于阈值的通知将被丢弃并记录 info 日志。

## 环境变量

| 变量                 | 默认值                                                 | 描述                        |
| -------------------- | ------------------------------------------------------ | --------------------------- |
| `REDIS_URL`          | `redis://127.0.0.1:6379/0`                             | Redis 连接 URL              |
| `POSTGRES_URL`       | `postgres://pipeflow:pipeflow@127.0.0.1:5432/pipeflow` | PostgreSQL 连接 URL         |
| `CG_API_KEY`         | —                                                      | CoinGecko API 密钥          |
| `CMC_API_KEY`        | —                                                      | CoinMarketCap API 密钥      |
| `TELEGRAM_BOT_TOKEN` | —                                                      | 告警所需                    |
| `TELEGRAM_CHAT_ID`   | —                                                      | 接收告警的 Telegram Chat ID |

## 变量语法示例

本示例演示了多种变量语法：

| 语法              | 示例                                     | 描述                       |
| ----------------- | ---------------------------------------- | -------------------------- |
| `${VAR:-default}` | `${REDIS_URL:-redis://127.0.0.1:6379/0}` | 配置时环境变量（带默认值） |
| `$META.field`     | `$META.source_node`                      | 运行时访问消息元数据       |
| `$VAR`            | `$NOW`, `$TIMESTAMP`                     | 内置变量                   |
| `$.path`          | `$.data[0].symbol`                       | 用于载荷提取的 JSONPath    |
| `{{ }}`           | `crypto:{{ $.name }}`                    | 模板插值                   |
