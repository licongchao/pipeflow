# 系统配置

[English](SYSTEM.md)

## Internal Channels (内部通道)

内部通道在 `pipeline.internal` 下配置。每个通道可以配置下游路由、缓冲大小和日志。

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
      to: [] # 允许为空
      log:
        enabled: true
        level: debug
    dlq:
      to: [dlq_file]
```

默认日志级别：

- `audit`/`metric`：`debug`
- `notify`：`info`
- `event`/`dlq`：`warn`

如果消息投递到内部通道，其 payload 必须匹配对应结构，否则会被丢弃并记录警告。

## 系统默认值

```yaml
system:
  channel_size: 256 # Transform/Sink/Internal 通道默认缓冲
  shutdown_timeout: 5s
  metrics_log_interval: 60s
  data_dir: "./data"
```

`data_dir` 用于内部持久化（如 notify 的静默状态）。

## 重试默认值

`system.retry` 定义支持重试节点的默认策略（目前是 `http_client` 源）。节点未设置 `retry`
时会继承该策略；两者都缺失则不重试。

```yaml
system:
  retry:
    max_retries: 3
    initial_delay: 1s
    max_delay: 30s
    backoff_factor: 2.0
```

## 通知默认值

系统级通知默认值可在 `system.notify.silence` 和 `system.notify.active_window` 下配置。
设置后，notify sinks 可以覆盖特定字段或省略这些块以继承系统默认值。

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

每个 sink 的覆盖示例：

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

## 管理 API

内部管理 API 提供健康检查、指标与配置查看。

```yaml
system:
  api:
    enabled: true # 默认: false
    port: 8000 # 默认: 8000
    bind: "127.0.0.1" # 默认: 127.0.0.1 (仅 localhost)
```

Endpoints:

- `GET /health`: 健康检查 (返回 `{"status": "ok"}`)
- `GET /metrics`: Prometheus 指标
- `GET /config`: 运行时配置 (JSON)
- `GET /config/graph`: 管道拓扑图 (JSON)
