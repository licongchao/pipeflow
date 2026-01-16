# 管道示例 (Pipeline Examples)

[English](README.md)

本目录包含演示 pipeflow 特性的示例管道配置。

## 示例（按复杂度）

### 初级 (Beginner)

| 文件                         | 描述                                                       |
| ---------------------------- | ---------------------------------------------------------- |
| `source_http_poll.yaml`      | 基础 HTTP 轮询并输出到控制台。包含解释所有选项的详细注释。 |
| `source_http_server.yaml`    | HTTP webhook 输入并输出到控制台。                          |
| `source_file.yaml`           | 从文件读取行并打印到控制台。                               |
| `source_sql.yaml`            | 轮询 SQLite 数据库并将每行打印到控制台。                   |
| `feature_dlq_consumer.yaml`  | 用于错误消息处理的死信队列 (Dead Letter Queue) 设置。      |
| `source_redis.yaml`          | Redis GET 轮询并进行 SET + TTL 输出。                      |
| `sink_notify.yaml`           | 将系统通知路由到 Email、Telegram 和 Webhook Sink。         |
| `feature_system_config.yaml` | 系统配置示例 (DLQ, Event logs, 文件轮转)。                 |

### 中级 (Intermediate)

| 文件                    | 描述                                                                              |
| ----------------------- | --------------------------------------------------------------------------------- |
| `sink_file.yaml`        | HTTP 轮询 + 过滤 (filter) + 映射 (remap) Transform，多格式文件输出。              |
| `pipeline_complex.yaml` | 多 Source 扇出到多个 Sink，演示 DAG 拓扑。                                        |
| `sink_sql.yaml`         | HTTP 轮询到 SQLite，主要演示确定性哈希 ID + SQL UPSERT (insert-only created_at)。 |
| `transform_window.yaml` | 窗口聚合 (Window Aggregation) 示例。                                              |
| `transform_split.yaml`  | Split Transform 示例 (1-to-N 消息拆分)。                                          |

### 高级 / 真实案例 (Advanced / Real-World)

| 文件                     | 描述                                                                     |
| ------------------------ | ------------------------------------------------------------------------ |
| `crypto_redis_postgres/` | 真实世界的加密货币指标管道，输出到 Redis 和 Postgres，带有带标签的指标。 |

## 如何运行

```bash
# 运行单个配置文件
cargo run -- run examples/source_http_poll.yaml

# 运行并显示详细/调试输出
cargo run -- -v run examples/source_http_poll.yaml

# 校验配置但不运行
cargo run -- config validate examples/source_http_poll.yaml

# 显示合并 + 标准化后的配置
cargo run -- config show examples/source_http_poll.yaml --format yaml

# 从目录运行 (合并所有 YAML 文件)
cargo run -- run examples/crypto_redis_postgres/
```

## 配置技巧

### 缓冲区大小调整

`output_buffer_size` 参数控制广播通道容量：

```yaml
system:
  output_buffer_size: 1024 # 默认值
```

指南:

- **低延迟** (< 100 msg/s): 保持默认 1024
- **高吞吐** (> 1000 msg/s): 增加到 4096 或更高
- **内存受限**: 减少到 256-512

每个 Source 单独覆盖:

```yaml
sources:
  - id: high_frequency_source
    type: http_client
    output_buffer_size: 4096 # 仅为此 Source 覆盖
```

### 控制台输出格式

```yaml
sinks:
  - id: console_out
    type: console
    config:
      format: pretty # 默认: 带缩进的 JSON (含元数据)
      # format: json  # 紧凑的单行 JSON
      # format: text  # 仅 Payload，无 JSON 格式化
```

### 文件输出格式

```yaml
sinks:
  - id: file_out
    type: file
    config:
      path: "./output.jsonl"
      format: jsonl # 默认: JSON Lines
      # format: tsv   # Tab-separated values (制表符分隔)
      # format: csv   # Comma-separated values (逗号分隔)
      append: true # 追加到现有文件 (默认)
      include_header: false # TSV/CSV 的标题行
```
