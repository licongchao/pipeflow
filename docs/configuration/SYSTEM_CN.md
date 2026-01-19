# 系统配置 (System Configuration)

[English](SYSTEM.md)

## 系统 Sink (System Sinks)

系统 sink (dlq, event, audit) 是内置 sink，支持配置文件轮转策略。

```yaml
system:
  # 所有系统 sink 的基础目录 (默认: "./data")
  # Sinks 将写入 "data_dir/{dlq,event,audit}/system_{type}.jsonl"
  data_dir: "./data"

  sinks:
    # 死信队列 (DLQ) 配置
    dlq:
      enabled: true
      rotation:
        max_size_bytes: 10485760 # 10MB
        max_age_seconds: 86400 # 24h

    # 系统事件 (错误, 启动信息)
    event:
      enabled: true
      rotation:
        max_size_bytes: 10485760

    # 审计日志
    audit:
      enabled: true
      rotation:
        max_age_seconds: 86400
```

## 重试默认值 (Retry Defaults)

`system.retry` 用于配置支持重试的节点默认策略（当前为 `http_client` source）。
当节点未设置 `retry` 时会继承此策略；两者都未设置则不重试。

```yaml
system:
  retry:
    max_retries: 3
    initial_delay: 1s
    max_delay: 30s
    backoff_factor: 2.0
```

## 通知默认值 (Notification Defaults)

系统级通知默认值可以在 `system.notify.silence` 和 `system.notify.active_window` 下配置。设置后，notify sinks 可以覆盖特定字段或省略这些块以继承系统默认值。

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

Sink 级覆盖示例:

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

## 管理 API (Management API)

内部管理 API 提供健康检查、指标监控和配置检查功能。

```yaml
system:
  api:
    enabled: true # 默认: false
    port: 8000 # 默认: 8000
    bind: "127.0.0.1" # 默认: 127.0.0.1 (仅 localhost)
```

端点:

- `GET /health`: 健康检查 (返回 `{"status": "ok"}`)
- `GET /metrics`: Prometheus 指标
- `GET /config`: 运行时配置 (JSON)
- `GET /config/graph`: 管道拓扑图 (JSON)
