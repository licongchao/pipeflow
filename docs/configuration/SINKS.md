# Sink Configuration

[中文](SINKS_CN.md)

## Console Sink

| Parameter | Default  | Description                                                                      |
| --------- | -------- | -------------------------------------------------------------------------------- |
| `format`  | `pretty` | Output format: `pretty` (indented JSON), `json` (compact), `text` (payload only) |

## File Sink

| Parameter        | Default | Description                                   |
| ---------------- | ------- | --------------------------------------------- |
| `path`           | —       | Output file path (required)                   |
| `format`         | `jsonl` | Output format: `jsonl`, `tsv`, `csv`          |
| `append`         | `true`  | Append to existing file; `false` to overwrite |
| `include_header` | `false` | Include header row for TSV/CSV formats        |

## Redis Sink

| Parameter | Default | Description                                 |
| --------- | ------- | ------------------------------------------- |
| `url`     | —       | Redis connection URL                        |
| `key`     | —       | Key mapping (`from` or `value`)             |
| `value`   | —       | Value mapping (`from` or `value`)           |
| `ttl`     | —       | Optional TTL for `SETEX` (e.g. `30s`, `5m`) |

## Notify Sink

The notify sink supports `email`, `webhook`, and `telegram` providers. Templates support
static text, JSONPath (e.g. `$.message`), and `{{ }}` interpolation.

### Email Provider

| Parameter       | Default    | Description                                                    |
| --------------- | ---------- | -------------------------------------------------------------- |
| `provider`      | —          | `email`                                                        |
| `smtp.server`   | —          | SMTP server hostname                                           |
| `smtp.port`     | provider   | SMTP port (optional)                                           |
| `smtp.username` | —          | SMTP auth username (optional)                                  |
| `smtp.password` | —          | SMTP auth password (optional)                                  |
| `smtp.security` | `starttls` | `starttls` or `none`                                           |
| `from`          | —          | From address                                                   |
| `to`            | —          | Recipient list                                                 |
| `subject`       | default    | Optional subject template                                      |
| `message`       | default    | Optional message template                                      |
| `min_severity`  | —          | Minimum severity to send (`info`/`warning`/`error`/`critical`) |
| `active_window` | —          | Optional active window config object                           |
| `silence`       | —          | Optional silence config object                                 |

### Webhook Provider

| Parameter       | Default | Description                                                    |
| --------------- | ------- | -------------------------------------------------------------- |
| `provider`      | —       | `webhook`                                                      |
| `url`           | —       | Target URL                                                     |
| `method`        | `POST`  | `POST`, `PUT`, `PATCH`                                         |
| `headers`       | `{}`    | Optional request headers                                       |
| `timeout`       | `30s`   | Request timeout                                                |
| `body`          | `full`  | `payload` or `full`                                            |
| `message`       | default | Optional message template (used by `full`)                     |
| `min_severity`  | —       | Minimum severity to send (`info`/`warning`/`error`/`critical`) |
| `active_window` | —       | Optional active window config object                           |
| `silence`       | —       | Optional silence config object                                 |

### Telegram Provider

| Parameter                  | Default                    | Description                                                    |
| -------------------------- | -------------------------- | -------------------------------------------------------------- |
| `provider`                 | —                          | `telegram`                                                     |
| `bot_token`                | —                          | Bot token                                                      |
| `chat_id`                  | —                          | Chat ID                                                        |
| `api_base_url`             | `https://api.telegram.org` | API base URL (optional)                                        |
| `parse_mode`               | —                          | `MarkdownV2` or `HTML`                                         |
| `disable_web_page_preview` | —                          | Disable link previews                                          |
| `timeout`                  | `30s`                      | Request timeout                                                |
| `message`                  | default                    | Optional message template                                      |
| `min_severity`             | —                          | Minimum severity to send (`info`/`warning`/`error`/`critical`) |
| `active_window`            | —                          | Optional active window config object                           |
| `silence`                  | —                          | Optional silence config object                                 |

`silence` object fields:

| Field     | Default  | Description                                                        |
| --------- | -------- | ------------------------------------------------------------------ |
| `window`  | —        | Silence window (e.g. `2h`); optional if system defaults provide it |
| `backend` | `memory` | `memory` or `redis` (falls back to system default if set)          |
| `key`     | —        | Optional silence key template                                      |
| `redis`   | —        | Redis config when backend is `redis`                               |

`silence.redis` fields:

| Field        | Default                    | Description          |
| ------------ | -------------------------- | -------------------- |
| `url`        | —                          | Redis connection URL |
| `key_prefix` | `pipeflow:notify:silence:` | Redis key prefix     |

`active_window` object fields:

| Field             | Default | Description                                                               |
| ----------------- | ------- | ------------------------------------------------------------------------- |
| `start`           | —       | Window start time (`HH:MM`)                                               |
| `end`             | —       | Window end time (`HH:MM`)                                                 |
| `timezone`        | local   | IANA timezone (e.g. `Asia/Shanghai`)                                      |
| `days`            | all     | Active days (`mon`..`sun`)                                                |
| `bypass_severity` | —       | Severity threshold to bypass window (`info`/`warning`/`error`/`critical`) |

When `active_window` is set, notifications outside the window are delayed until the next
window start. If `bypass_severity` is set and the notification severity meets or exceeds
it, the alert is sent immediately even outside the window.
`start` and `end` must not be equal.

## HTTP Client Sink

| Parameter | Default | Description                                                             |
| --------- | ------- | ----------------------------------------------------------------------- |
| `url`     | —       | Target URL                                                              |
| `method`  | `POST`  | `POST`, `PUT`, `PATCH`                                                  |
| `headers` | `{}`    | Optional request headers                                                |
| `fields`  | —       | Optional field mappings for request body                                |
| `timeout` | `30s`   | Request timeout                                                         |
| `auth`    | —       | Optional auth config (see [SOURCES.md#http-auth](SOURCES.md#http-auth)) |

## SQL Sink

| Parameter    | Default  | Description                                 |
| ------------ | -------- | ------------------------------------------- |
| `driver`     | `sqlite` | `sqlite` or `postgres`                      |
| `connection` | —        | Connection string or SQLite path            |
| `table`      | —        | Target table name                           |
| `columns`    | —        | Column mappings (`from` or `value`)         |
| `upsert`     | —        | Optional UPSERT config (`conflict_columns`) |

`columns` supports:

| Field         | Default | Description                                                           |
| ------------- | ------- | --------------------------------------------------------------------- |
| `name`        | —       | Column name                                                           |
| `from`        | —       | JSONPath-like source                                                  |
| `value`       | —       | Static value (`$NOW`, `$UUID`, `$TIMESTAMP`, `$SOURCE_ID`, `$MSG_ID`) |
| `insert_only` | `false` | Insert-only column (excluded from UPSERT updates)                     |
| `type`        | —       | Optional SQL type hint (mainly for Postgres)                          |

## Blackhole Sink

| Parameter | Default | Description           |
| --------- | ------- | --------------------- |
| —         | —       | Discards all messages |
