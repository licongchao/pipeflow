# System Configuration

[中文](SYSTEM_CN.md)

## Internal Channels

Internal channels are configured under `pipeline.internal`. Each channel can route to downstream
nodes, override buffer sizes, and control logging.

```yaml
pipeline:
  internal:
    event:
      to: [event_logger]
      channel_size: 128
      log:
        enabled: true
        level: warn
    audit:
      to: [] # Allowed to be empty
      log:
        enabled: true
        level: debug
    dlq:
      to: [dlq_file]
```

Defaults:

- `audit`/`metric` log level: `debug`
- `notify` log level: `info`
- `event`/`dlq` log level: `warn`

If a message targets an internal channel, the payload must match that channel’s schema, otherwise
it is dropped with a warning.

## System Defaults

```yaml
system:
  channel_size: 256 # Default buffer size for transform/sink/internal channels
  shutdown_timeout: 5s
  metrics_log_interval: 60s
  data_dir: "./data"
```

`data_dir` is used for internal persistence (e.g. notify silence state).

## Retry Defaults

`system.retry` defines a default retry policy for nodes that support retry (currently `http_client`
sources). If a node omits its `retry` block, it inherits this policy. If both are missing, no retry
is performed.

```yaml
system:
  retry:
    max_retries: 3
    initial_delay: 1s
    max_delay: 30s
    backoff_factor: 2.0
```

## Notification Defaults

System-level notify defaults can be configured under `system.notify.silence` and
`system.notify.active_window`. When set, notify sinks can override specific fields or
omit these blocks to inherit the system defaults.

```yaml
system:
  notify:
    silence:
      window: 2h
      key: "{{ $.alert_key }}"
    active_window:
      start: "08:00"
      end: "22:00"
      timezone: "Asia/Shanghai"
      days: ["mon", "tue", "wed", "thu", "fri"]
      bypass_severity: error
```

Per-sink override example:

```yaml
pipeline:
  sinks:
    - id: notify_webhook
      type: notify::webhook
      config:
        url: "https://example.com/webhook"
        silence:
          key: "{{ $.name }}|{{ $.labels.host }}"
```

## Management API

The internal management API provides health checks, metrics, and configuration inspection.

```yaml
system:
  api:
    enabled: true # Default: false
    port: 8000 # Default: 8000
    bind: "127.0.0.1" # Default: 127.0.0.1 (localhost only)
```

Endpoints:

- `GET /health`: Health check (returns `{"status": "ok"}`)
- `GET /metrics`: Prometheus metrics
- `GET /config`: Runtime configuration (JSON)
- `GET /config/graph`: Pipeline topology graph (JSON)
