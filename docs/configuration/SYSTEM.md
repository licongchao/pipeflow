# System Configuration

[中文](SYSTEM_CN.md)

## System Sinks

System sinks (dlq, event, audit) are built-in sinks that can be configured with file rotation policies.

```yaml
system:
  # Base directory for all system sinks (default: "./data")
  # Sinks will write to "data_dir/{dlq,event,audit}/system_{type}.jsonl"
  data_dir: "./data"

  sinks:
    # Dead Letter Queue configuration
    dlq:
      enabled: true
      rotation:
        max_size_bytes: 10485760 # 10MB
        max_age_seconds: 86400 # 24h

    # System events (errors, startup info)
    event:
      enabled: true
      rotation:
        max_size_bytes: 10485760

    # Audit logs
    audit:
      enabled: true
      rotation:
        max_age_seconds: 86400
```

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
      type: notify
      config:
        provider: webhook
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
