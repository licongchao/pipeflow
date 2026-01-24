# Source Configuration

[中文](SOURCES_CN.md)

## Common Source Options

| Parameter | Default | Description |
| --------- | ------- | ----------- |
| `to`      | —       | Required list of downstream targets (transforms, sinks, or internal channels) |
| `ttl`     | —       | Optional TTL value (string or number) attached to `$META.ttl` for downstream use; `0` disables expiration |

These fields live alongside `id` and `type` (not inside `config`).

## File Source

| Parameter  | Default | Description                              |
| ---------- | ------- | ---------------------------------------- |
| `path`     | —       | Path to the file to read                 |
| `mode`     | `tail`  | `tail` (follow) or `oneshot` (read once) |
| `interval` | `1s`    | Poll interval for `tail` mode            |

## Redis Source

| Parameter    | Default | Description                                                                                            |
| ------------ | ------- | ------------------------------------------------------------------------------------------------------ |
| `url`        | —       | Redis connection URL                                                                                   |
| `key`        | —       | Key to fetch                                                                                           |
| `mode`       | `poll`  | `poll` or `oneshot`                                                                                    |
| `interval`   | `5s`    | Poll interval (only for `poll` mode)                                                                   |
| `schedule`   | —       | Cron expression (5 or 6 fields; 5-field schedules assume `0` seconds); when set, `interval` is ignored |
| `parse_json` | `true`  | Parse JSON values when possible                                                                        |

## HTTP Client Source

| Parameter          | Default | Description                                                                                                                                           |
| ------------------ | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `urls`             | —       | List of target URL objects                                                                                                                             |
| `interval`         | `60s`   | Poll interval when `schedule` is not set                                                                                                              |
| `schedule`         | —       | Cron expression (5 or 6 fields; 5-field schedules assume `0` seconds, e.g., `0 0 * * *` for daily 00:00, local time); when set, `interval` is ignored |
| `method`           | `GET`   | HTTP method (`GET`, `POST`, `PUT`, `DELETE`)                                                                                                          |
| `headers`          | `{}`    | Optional request headers                                                                                                                              |
| `error_body_limit` | `2048`  | Max error response body length included in errors                                                                                                     |
| `auth`             | —       | Optional auth config (see HTTP Auth section)                                                                                                          |
| `expect_status`    | —       | Optional list of accepted status codes                                                                                                                |
| `expect_body`      | —       | Optional body validation rules                                                                                                                        |
| `retry`            | —       | Optional retry policy; inherits from `system.retry` when omitted                                                                                      |

Each interval/schedule cycle fetches all URLs and emits one message per URL. Each message includes `$META.tags.name` and `$META.tags.url` for disambiguation.

Each `urls` entry supports:

| Field | Description                 |
| ----- | --------------------------- |
| name  | Endpoint name (required)    |
| url   | Target URL to request (required) |

`expect_body` supports:

| Field          | Default | Description                                 |
| -------------- | ------- | ------------------------------------------- |
| `path`         | —       | JSONPath to extract value                   |
| `eq`           | —       | Expected value (requires `path`)            |
| `ne`           | —       | Not-equal value (requires `path`)           |
| `contains`     | —       | Response body must contain this keyword     |
| `not_contains` | —       | Response body must NOT contain this keyword |

`retry` supports:

| Field            | Default | Description                                   |
| ---------------- | ------- | --------------------------------------------- |
| `max_retries`    | `3`     | Maximum number of retry attempts              |
| `initial_delay`  | `1s`    | Initial delay before the first retry          |
| `max_delay`      | `30s`   | Maximum delay between retries                 |
| `backoff_factor` | `2.0`   | Exponential backoff multiplier (>= 1.0)       |

## HTTP Server Source

| Parameter | Default | Description                                  |
| --------- | ------- | -------------------------------------------- |
| `bind`    | —       | Bind address                                 |
| `path`    | `/`     | Request path                                 |
| `auth`    | —       | Optional auth config (see HTTP Auth section) |

## SQL Source

| Parameter    | Default  | Description                                                                                                         |
| ------------ | -------- | ------------------------------------------------------------------------------------------------------------------- |
| `driver`     | `sqlite` | `sqlite` or `postgres`                                                                                              |
| `connection` | —        | Connection string or SQLite path                                                                                    |
| `query`      | —        | Query to execute                                                                                                    |
| `interval`   | `60s`    | Poll interval when `schedule` is not set                                                                            |
| `schedule`   | —        | Cron expression (5 or 6 fields; 5-field schedules assume `0` seconds); when set, `interval` is ignored (local time) |

## HTTP Auth

The `auth` block is shared by `http_client` sources/sinks and the `http_server` source.

| Type      | Parameters             | Description              |
| --------- | ---------------------- | ------------------------ |
| `basic`   | `username`, `password` | HTTP Basic auth          |
| `bearer`  | `token`                | Bearer token header      |
| `api_key` | `header`, `key`        | Custom header key/value  |
| `header`  | `name`, `value`        | Generic header key/value |
