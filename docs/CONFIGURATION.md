# Configuration Reference

This document provides detailed configuration parameters for pipeflow nodes.

## Sink Configuration

### Console Sink

| Parameter | Default  | Description                                                                      |
| --------- | -------- | -------------------------------------------------------------------------------- |
| `format`  | `pretty` | Output format: `pretty` (indented JSON), `json` (compact), `text` (payload only) |

### File Sink

| Parameter        | Default | Description                                   |
| ---------------- | ------- | --------------------------------------------- |
| `path`           | —       | Output file path (required)                   |
| `format`         | `jsonl` | Output format: `jsonl`, `tsv`, `csv`          |
| `append`         | `true`  | Append to existing file; `false` to overwrite |
| `include_header` | `false` | Include header row for TSV/CSV formats        |

### Redis Sink

| Parameter | Default | Description                                 |
| --------- | ------- | ------------------------------------------- |
| `url`     | —       | Redis connection URL                        |
| `key`     | —       | Key mapping (`from` or `value`)             |
| `value`   | —       | Value mapping (`from` or `value`)           |
| `ttl`     | —       | Optional TTL for `SETEX` (e.g. `30s`, `5m`) |

### Notify Sink

The notify sink supports `email`, `webhook`, and `telegram` providers. Templates support
static text, JSONPath (e.g. `$.message`), and `{{ }}` interpolation.

#### Email Provider

| Parameter       | Default    | Description                   |
| --------------- | ---------- | ----------------------------- |
| `provider`      | —          | `email`                       |
| `smtp.server`   | —          | SMTP server hostname          |
| `smtp.port`     | provider   | SMTP port (optional)          |
| `smtp.username` | —          | SMTP auth username (optional) |
| `smtp.password` | —          | SMTP auth password (optional) |
| `smtp.security` | `starttls` | `starttls` or `none`          |
| `from`          | —          | From address                  |
| `to`            | —          | Recipient list                |
| `subject`       | default    | Optional subject template     |
| `message`       | default    | Optional message template     |

#### Webhook Provider

| Parameter  | Default | Description                                |
| ---------- | ------- | ------------------------------------------ |
| `provider` | —       | `webhook`                                  |
| `url`      | —       | Target URL                                 |
| `method`   | `POST`  | `POST`, `PUT`, `PATCH`                     |
| `headers`  | `{}`    | Optional request headers                   |
| `timeout`  | `30s`   | Request timeout                            |
| `body`     | `full`  | `payload` or `full`                        |
| `message`  | default | Optional message template (used by `full`) |

#### Telegram Provider

| Parameter                  | Default                    | Description               |
| -------------------------- | -------------------------- | ------------------------- |
| `provider`                 | —                          | `telegram`                |
| `bot_token`                | —                          | Bot token                 |
| `chat_id`                  | —                          | Chat ID                   |
| `api_base_url`             | `https://api.telegram.org` | API base URL (optional)   |
| `parse_mode`               | —                          | `MarkdownV2` or `HTML`    |
| `disable_web_page_preview` | —                          | Disable link previews     |
| `timeout`                  | `30s`                      | Request timeout           |
| `message`                  | default                    | Optional message template |

**Example**:

```yaml
pipeline:
  transforms:
    - id: notify_passthrough
      inputs: [source::system::notify]
      outputs: [notify_webhook]
      steps: []

  sinks:
    - id: notify_webhook
      type: notify
      config:
        provider: webhook
        url: "https://example.com/webhook"
        body: full
        message: "Alert: {{ $.message }}"
```

## Source Configuration

### Redis Source

| Parameter    | Default | Description                          |
| ------------ | ------- | ------------------------------------ |
| `url`        | —       | Redis connection URL                 |
| `key`        | —       | Key to fetch                         |
| `mode`       | `poll`  | `poll` or `oneshot`                  |
| `interval`   | `5s`    | Poll interval (only for `poll` mode) |
| `parse_json` | `true`  | Parse JSON values when possible      |
