# 真实案例: 加密货币信息采集

[English](README.md)

本目录提供了一个完整的真实场景示例：通过 CoinGecko 和 alternative.me 获取价格与全球市场指标，
将归一化指标写入 Redis 与 PostgreSQL，并从 alternative.me 获取恐惧与贪婪指数 (Fear & Greed Index)。

## 目录内容

管道配置文件按数据流组织：

| 文件                 | 描述                                      |
| -------------------- | ----------------------------------------- |
| `global.yaml`               | 系统配置 (可选覆盖)                       |
| `coingecko_global.yaml`     | 全球加密货币指标 (CoinGecko) → Redis + PostgreSQL |
| `alternative_global.yaml`   | 全球加密货币指标 (alternative.me) → Redis + PostgreSQL |
| `coingecko_prices.yaml`     | BTC/ETH/SOL/BNB + ETH/BTC 价格采集 (CoinGecko) → Redis + PostgreSQL |
| `alternative_prices.yaml`   | BTC/ETH/SOL 价格采集 (alternative.me) → Redis + PostgreSQL |
| `redis_price_alerts.yaml`   | 从 Redis 窗口均值触发价格告警 → Telegram     |
| `alternative_fng.yaml`      | 恐惧与贪婪指数 → Redis + PostgreSQL       |
| `coingecko_exchanges.yaml`  | Top 10 交易所指标 → Redis + PostgreSQL    |
| `docker-compose.yml` | 本地依赖 (Redis + PostgreSQL)             |
| `schema.sql`         | 数据库建表脚本                            |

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

管理 API 已启用，监听端口 8000，默认绑定到 localhost。

- 健康检查: `http://localhost:8000/health`
- 指标监控: `http://localhost:8000/metrics`

> **安全说明:** API 仅供内部使用（如 Kubernetes 探针、本地 Prometheus）。
> 如需外部访问，请使用带认证的反向代理。

## Redis 键命名约定

- 最新价格 (按币种): `crypto:BTC` / `crypto:ETH` / `crypto:SOL` / `crypto:BNB` (TTL: 120s)
- 全球指标: `crypto:active_cryptocurrencies` / `crypto:bitcoin_dominance` 等 (TTL: 24h)
- 交易所指标: `crypto:exchange:<id>:trust_score` / `crypto:exchange:<id>:trade_volume_24h_btc` / `crypto:exchange:<id>:trade_volume_24h_btc_normalized` (TTL: 24h)
- ETH/BTC 价格: `crypto:ETH/BTC` (TTL: 120s)
- 最新恐惧与贪婪指数: `crypto:fear_greed_index` (TTL: 6m)

## 数据库表说明

- `metrics`: 统一指标表，包含 `name`/`unit`/`value`，用于指标分类的 `category`，以及用于资产元数据（例如 symbol, pair）的 JSON `tags`。
- `system_events`: 存储系统级事件（例如启动、错误），包含 `severity`、`payload` 和 `labels`。
- `system_audits`: 记录管道操作（Source/Transform/Sink 活动），包含 `status`、`duration` 和 `error` 详情。
- `system_dlq`: 死信队列 (Dead Letter Queue) 用于存储失败消息，保留 `payload` 和处理上下文 (`chain_depth`, `correlation_id`)。

## 采集说明

- 价格: CoinGecko 每 60 秒获取一次 BTC/ETH/SOL/BNB 和 ETH/BTC；alternative.me 每 60 秒获取一次 BTC/ETH/SOL。
- 全球指标: CoinGecko 每 20 分钟获取一次全球市场数据；alternative.me 每 20 分钟获取一次。
- 交易所: 每 60 分钟获取 Top 10 交易所（按 trust_score_rank）。
- 恐惧与贪婪指数: 使用 cron `0/20 * * * *` 每 20 分钟获取一次。
- 价格告警: 按固定频率读取 Redis，并基于窗口均值触发告警。

## 告警说明

- **FNG 告警**: 检查恐惧与贪婪指数，并在以下情况下触发告警：
  - 值 <= 25 (极度恐惧)
  - 值 >= 75 (极度贪婪)
- **价格告警 (BTC/ETH)**: 基于 Redis 窗口均值，在以下情况下触发告警：
  - BTC: > 95,000 或 < 90,000
  - ETH: > 3,300 或 < 3,000
- **ETH/BTC 比率告警**: 基于 Redis 窗口均值，在以下情况下触发告警：
  - 比率 < 0.034
  - 比率 > 0.042

## 活动窗口配置

示例在 `global.yaml` 中配置了通知的活动窗口：

| 参数              | 值                          | 描述                         |
| ----------------- | --------------------------- | ---------------------------- |
| `start`           | `07:00`                     | 窗口开始时间                 |
| `end`             | `23:00`                     | 窗口结束时间                 |
| `timezone`        | `Asia/Shanghai`             | IANA 时区                    |
| `days`            | `[mon, tue, wed, thu, fri]` | 活动日 (仅工作日)            |
| `bypass_severity` | `critical`                  | 严重告警 (Critical) 绕过窗口 |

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
| `PRICE_ALERT_INTERVAL` | `60s`                                                | 价格告警的 Redis 轮询间隔    |
| `PRICE_ALERT_WINDOW` | `5m`                                                  | 价格告警窗口均值大小         |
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
