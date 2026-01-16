# System Configuration

[中文](SYSTEM_CN.md)

## Notification Defaults

System-level notify defaults can be configured under `system.notify.silence` and
`system.notify.active_window`. When set, notify sinks can override specific fields or
omit these blocks to inherit the system defaults.

```yaml
system:
  notify:
    silence:
      window: 2h
      backend: redis
      key: "{{ $.alert_key }}"
      redis:
        url: "redis://127.0.0.1:6379/0"
        key_prefix: "pipeflow:notify:silence:"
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
