# 汇配置 (Sink Configuration)

[English](SINKS.md)

## 通用汇配置

| 参数           | 默认值 | 描述                   |
| -------------- | ------ | ---------------------- |
| `channel_size` | —      | 可选通道缓冲大小覆盖   |

## Console Sink (控制台汇)

| 参数     | 默认值   | 描述                                                           |
| -------- | -------- | -------------------------------------------------------------- |
| `format` | `pretty` | 输出格式: `pretty` (缩进 JSON), `json` (紧凑), `text` (仅负载) |

## File Sink (文件汇)

| 参数             | 默认值  | 描述                            |
| ---------------- | ------- | ------------------------------- |
| `path`           | —       | 输出文件路径 (必须)             |
| `format`         | `jsonl` | 输出格式: `jsonl`, `tsv`, `csv` |
| `append`         | `true`  | 追加到现有文件；`false` 则覆盖  |
| `include_header` | `false` | TSV/CSV 格式是否包含标题行      |

## Redis Sink (Redis 汇)

| 参数    | 默认值 | 描述                                  |
| ------- | ------ | ------------------------------------- |
| `url`   | —      | Redis 连接 URL                        |
| `key`   | —      | 键映射 (`from` 或 `value`)            |
| `value` | —      | 值映射 (`from` 或 `value`)            |
| `ttl`   | —      | `SETEX` 的可选 TTL (例如 `30s`, `5m`, `120`); `0` 表示不设置过期 |

`ttl` 也支持动态对象：`ttl: { from: "$META.ttl", default: "24h" }`。

## Notify Sinks (通知汇)

Notify 汇使用 `type: notify::email`、`notify::webhook` 或 `notify::telegram`。模板支持静态文本、JSONPath (如 `$.message`) 和 `{{ }}` 插值。

### Email Provider

| 参数            | 默认值     | 描述                                                     |
| --------------- | ---------- | -------------------------------------------------------- |
| `smtp.server`   | —          | SMTP 服务器主机名                                        |
| `smtp.port`     | provider   | SMTP 端口 (可选)                                         |
| `smtp.username` | —          | SMTP 认证用户名 (可选)                                   |
| `smtp.password` | —          | SMTP 认证密码 (可选)                                     |
| `smtp.security` | `starttls` | `starttls` 或 `none`                                     |
| `from`          | —          | 发件人地址                                               |
| `to`            | —          | 收件人列表                                               |
| `subject`       | default    | 可选主题模板                                             |
| `message`       | default    | 可选消息模板                                             |
| `min_severity`  | —          | 发送的最低严重级别 (`info`/`warning`/`error`/`critical`) |
| `active_window` | —          | 可选活动窗口配置对象                                     |
| `silence`       | —          | 可选静默配置对象                                         |

### Webhook Provider

| 参数            | 默认值  | 描述                                                     |
| --------------- | ------- | -------------------------------------------------------- |
| `url`           | —       | 目标 URL                                                 |
| `method`        | `POST`  | `POST`, `PUT`, `PATCH`                                   |
| `headers`       | `{}`    | 可选请求头                                               |
| `timeout`       | `30s`   | 请求超时                                                 |
| `body`          | `full`  | `payload` 或 `full`                                      |
| `message`       | default | 可选消息模板 (由 `full` 使用)                            |
| `min_severity`  | —       | 发送的最低严重级别 (`info`/`warning`/`error`/`critical`) |
| `active_window` | —       | 可选活动窗口配置对象                                     |
| `silence`       | —       | 可选静默配置对象                                         |

### Telegram Provider

| 参数                       | 默认值                     | 描述                                                     |
| -------------------------- | -------------------------- | -------------------------------------------------------- |
| `bot_token`                | —                          | Bot Token                                                |
| `chat_id`                  | —                          | Chat ID                                                  |
| `api_base_url`             | `https://api.telegram.org` | API 基础 URL (可选)                                      |
| `parse_mode`               | —                          | `MarkdownV2` 或 `HTML`                                   |
| `disable_web_page_preview` | —                          | 禁用链接预览                                             |
| `timeout`                  | `30s`                      | 请求超时                                                 |
| `message`                  | default                    | 可选消息模板                                             |
| `min_severity`             | —                          | 发送的最低严重级别 (`info`/`warning`/`error`/`critical`) |
| `active_window`            | —                          | 可选活动窗口配置对象                                     |
| `silence`                  | —                          | 可选静默配置对象                                         |

`silence` 对象字段:

| 字段      | 默认值   | 描述                                             |
| --------- | -------- | ------------------------------------------------ |
| `window`  | —        | 静默窗口 (例如 `2h`); 如果系统默认值提供了则可选 |
| `key`     | —        | 可选静默键模板                                   |

`active_window` 对象字段:

| 字段              | 默认值 | 描述                                                         |
| ----------------- | ------ | ------------------------------------------------------------ |
| `start`           | —      | 窗口开始时间 (`HH:MM`)                                       |
| `end`             | —      | 窗口结束时间 (`HH:MM`)                                       |
| `timezone`        | local  | IANA 时区 (例如 `Asia/Shanghai`)                             |
| `days`            | all    | 活动天数 (`mon`..`sun`)                                      |
| `bypass_severity` | —      | 绕过窗口的严重级别阈值 (`info`/`warning`/`error`/`critical`) |

当设置了 `active_window` 时，窗口外的通知将延迟到下一个窗口开始时发送。如果设置了 `bypass_severity` 且通知严重级别达到或超过该值，即使在窗口外也会立即发送警报。
`start` 和 `end` 不能相等。

## HTTP Client Sink (HTTP 客户端汇)

| 参数      | 默认值 | 描述                                                                 |
| --------- | ------ | -------------------------------------------------------------------- |
| `url`     | —      | 目标 URL                                                             |
| `method`  | `POST` | `POST`, `PUT`, `PATCH`                                               |
| `headers` | `{}`   | 可选请求头                                                           |
| `fields`  | —      | 请求体的可选字段映射                                                 |
| `timeout` | `30s`  | 请求超时                                                             |
| `auth`    | —      | 可选认证配置 (见 [SOURCES_CN.md#http-auth](SOURCES_CN.md#http-auth)) |

## HTTP Server Sink (HTTP 服务端汇)

| 参数   | 默认值 | 描述                             |
| ------ | ------ | -------------------------------- |
| `bind` | —      | 绑定地址 (如 `0.0.0.0:8081`)     |
| `path` | `/`    | 请求路径                         |
| `auth` | —      | 可选认证配置 (见 [SOURCES_CN.md#http-auth](SOURCES_CN.md#http-auth)) |

## SQL Sink (SQL 汇)

| 参数         | 默认值   | 描述                                  |
| ------------ | -------- | ------------------------------------- |
| `driver`     | `sqlite` | `sqlite` 或 `postgres`                |
| `connection` | —        | 连接字符串或 SQLite 路径              |
| `table`      | —        | 目标表名                              |
| `columns`    | —        | 列映射 (`from` 或 `value`)            |
| `upsert`     | —        | 可选 UPSERT 配置 (`conflict_columns`) |

`columns` 支持:

| 字段          | 默认值  | 描述                                                            |
| ------------- | ------- | --------------------------------------------------------------- |
| `name`        | —       | 列名                                                            |
| `from`        | —       | 类似 JSONPath 的源                                              |
| `value`       | —       | 静态值 (`$NOW`, `$UUID`, `$TIMESTAMP`, `$SOURCE_ID`, `$MSG_ID`) |
| `insert_only` | `false` | 仅插入列 (UPSERT 更新时排除)                                    |
| `type`        | —       | 可选 SQL 类型提示 (主要用于 Postgres)                           |

## Blackhole Sink (黑洞汇)

| 参数 | 默认值 | 描述         |
| ---- | ------ | ------------ |
| —    | —      | 丢弃所有消息 |
